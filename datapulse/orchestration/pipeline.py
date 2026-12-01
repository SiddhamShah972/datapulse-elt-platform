"""End-to-end pipeline: extract -> bronze -> clean -> silver -> load -> snapshot -> model -> test -> publish."""

from __future__ import annotations

import logging
import os
import uuid
from datetime import date, datetime, timezone

import pandas as pd
import requests

from datapulse.config import PipelineConfig, SourceConfig
from datapulse.ingestion.api_client import RestApiExtractor
from datapulse.ingestion.file_ingestor import FileExtractor
from datapulse.orchestration.dag import DAG, Task, TaskResult
from datapulse.quality.checks import QualityRunner
from datapulse.storage.lake import DataLake
from datapulse.transform.cleaning import clean_records
from datapulse.transform.sql_runner import SqlModelRunner
from datapulse.warehouse.duckdb_warehouse import Warehouse

log = logging.getLogger(__name__)

STAGES = ("extract", "snapshot", "transform", "quality", "publish")


def _watermark_value(series: pd.Series) -> str | None:
    series = series.dropna()
    if series.empty:
        return None
    value = series.max()
    if isinstance(value, pd.Timestamp):
        if value.tzinfo is None and value == value.normalize():
            return value.date().isoformat()
        return value.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ") if value.tzinfo else value.isoformat()
    return str(value)


class Pipeline:
    def __init__(
        self,
        config: PipelineConfig,
        as_of: date | None = None,
        stages: list[str] | None = None,
        full_refresh: bool = False,
        sources: list[str] | None = None,
    ):
        self.cfg = config
        self.as_of = as_of or datetime.now(timezone.utc).date()
        self.stages = list(stages or STAGES)
        unknown = set(self.stages) - set(STAGES)
        if unknown:
            raise ValueError(f"unknown stage(s): {', '.join(sorted(unknown))}; valid: {', '.join(STAGES)}")
        self.full_refresh = full_refresh
        self.only_sources = set(sources or [])
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:6]
        self.wh = Warehouse(config.warehouse_path)
        self.lake = DataLake(config.lake_root, config.lake_storage_options)

    # ----------------------------------------------------------------- tasks
    def extract_load(self, source: SourceConfig) -> dict:
        today = datetime.now(timezone.utc).date()
        metrics: dict = {"source": source.name}
        if self.full_refresh:
            self.wh.reset_source(source.name)

        batches: list[tuple[list[dict], str | None, dict | None]] = []  # (records, file_name, file_meta)
        if source.type == "rest_api":
            watermark = self.wh.get_watermark(source.name)
            extractor = RestApiExtractor(source, watermark=watermark)
            batches.append((extractor.extract(), None, None))
            metrics.update(api=extractor.stats, watermark_before=watermark)
        else:
            extractor = FileExtractor(
                source,
                self.wh.processed_hashes(source.name),
                self.cfg.lake_storage_options if "://" in source.options["path"] else None,
            )
            for f in extractor.extract():
                batches.append((f.records, f.name, {"sha256": f.sha256, "size": f.size}))
            metrics["files"] = extractor.stats

        totals = {"extracted": 0, "loaded": 0, "updated": 0, "quarantined": 0, "duplicates_removed": 0}
        for i, (records, file_name, file_meta) in enumerate(batches):
            totals["extracted"] += len(records)
            if not records:
                continue
            batch_id = f"{self.run_id}_{i}"
            metrics.setdefault("bronze", []).append(self.lake.write_bronze(source.name, batch_id, records, today))

            result = clean_records(records, source.contract, source.name, self.run_id, source.children)
            if file_name:
                result.clean["_source_file"] = file_name
            totals["quarantined"] += result.stats["quarantined"]
            totals["duplicates_removed"] += result.stats["duplicates_removed"]
            self.wh.append(result.quarantine, "meta.quarantine")
            if result.stats["nullified_values"]:
                metrics.setdefault("nullified_values", {}).update(result.stats["nullified_values"])

            partition = f"ingest_date={today.isoformat()}"
            if not result.clean.empty:
                self.lake.write_parquet("silver", source.target, result.clean, batch_id, partition)
                load = self.wh.upsert(result.clean, source.target, source.primary_key, self.run_id)
                totals["loaded"] += load["inserted"]
                totals["updated"] += load["updated"]

            for child in source.children:
                sub = result.children[child["target"]]
                self.wh.append(sub.quarantine, "meta.quarantine")
                totals["quarantined"] += sub.stats.get("quarantined", 0)
                if not sub.clean.empty:
                    self.lake.write_parquet("silver", child["target"], sub.clean, batch_id, partition)
                    # replace the full set of children for every parent in this batch
                    parents = result.clean[child["parent_keys"]].drop_duplicates()
                    self._replace_children(child, parents)
                    load = self.wh.upsert(sub.clean, child["target"], child["primary_key"], self.run_id)
                    metrics.setdefault("children", {})[child["target"]] = load

            if file_meta:
                self.wh.record_file(source.name, file_name, file_meta["sha256"], file_meta["size"], len(records), self.run_id)

            inc = source.options.get("incremental")
            if inc and not result.clean.empty and inc["cursor_field"] in result.clean.columns:
                new_mark = _watermark_value(result.clean[inc["cursor_field"]])
                if new_mark:
                    self.wh.set_watermark(source.name, inc["cursor_field"], new_mark)
                    metrics["watermark_after"] = new_mark

        metrics.update(totals)
        log.info(
            "%s: extracted=%d inserted=%d updated=%d quarantined=%d duplicates_removed=%d",
            source.name,
            totals["extracted"],
            totals["loaded"],
            totals["updated"],
            totals["quarantined"],
            totals["duplicates_removed"],
        )
        return metrics

    def _replace_children(self, child: dict, parents: pd.DataFrame) -> None:
        target = child["target"]
        if not self.wh.table_exists(target) or parents.empty:
            return
        from datapulse.warehouse.duckdb_warehouse import ident, qualified

        fq = qualified(target)
        join = " AND ".join(f't."{ident(k)}" = p."{ident(k)}"' for k in child["parent_keys"])
        with self.wh._lock:
            self.wh.con.register("_parents", parents)
            try:
                self.wh.con.execute(f"DELETE FROM {fq} t WHERE EXISTS (SELECT 1 FROM _parents p WHERE {join})")
            finally:
                self.wh.con.unregister("_parents")

    def snapshot(self) -> dict:
        out = {}
        for snap in self.cfg.snapshots:
            if not self.wh.table_exists(snap["source_table"]):
                log.warning("snapshot %s skipped: %s not loaded yet", snap["name"], snap["source_table"])
                continue
            out[snap["name"]] = self.wh.snapshot_scd2(
                snap["name"],
                snap["source_table"],
                snap["unique_key"],
                snap["check_cols"],
                snap.get("columns"),
                snap.get("updated_at"),
            )
            log.info("snapshot %s: %s", snap["name"], out[snap["name"]])
        return out

    def transform(self) -> dict:
        runner = SqlModelRunner(self.cfg.models_dir, self.wh, {"as_of_date": self.as_of.isoformat()})
        return {"models": runner.run()}

    def quality(self) -> dict:
        ref_time = f"{self.as_of.isoformat()} 23:59:59+00"
        results = QualityRunner(self.wh, self.cfg.quality_file, ref_time).run(self.run_id)
        return {
            "passed": sum(r.status == "pass" for r in results),
            "warnings": sum(r.status == "warn" for r in results),
            "failed": sum(r.status == "fail" for r in results),
        }

    def publish(self) -> dict:
        """Export gold marts as Parquet to the lake for BI tools, notebooks and downstream teams."""
        published = {}
        tables = self.cfg.publish.get("tables", [])
        for table in tables:
            if not self.wh.table_exists(table):
                continue
            arrow = self.wh.query_arrow(f"SELECT * FROM {table}")
            name = table.split(".")[-1]
            published[table] = self.lake.write_arrow("gold", name, arrow, name)
        log.info("published %d marts to %s/gold", len(published), self.cfg.lake_root)
        return {"published": published}

    # ------------------------------------------------------------------ DAG
    def build_dag(self) -> DAG:
        dag = DAG(self.cfg.project)
        extract_tasks = []
        if "extract" in self.stages:
            for src in self.cfg.sources:
                if not src.enabled or (self.only_sources and src.name not in self.only_sources):
                    continue
                t = dag.add(Task(f"extract_load.{src.name}", lambda s=src: self.extract_load(s), retries=1, retry_delay=2))
                extract_tasks.append(t.name)
        prev = extract_tasks
        for stage in ("snapshot", "transform", "quality", "publish"):
            if stage in self.stages:
                dag.add(Task(stage, getattr(self, stage), deps=list(prev)))
                prev = [stage]
        return dag

    def run(self) -> dict:
        log.info(
            "run %s starting (env=%s, as_of=%s, stages=%s, full_refresh=%s)",
            self.run_id,
            self.cfg.environment,
            self.as_of,
            ",".join(self.stages),
            self.full_refresh,
        )
        self.wh.start_run(self.run_id, self.cfg.environment, self.as_of.isoformat(), self.full_refresh)
        dag = self.build_dag()

        def record(res: TaskResult) -> None:
            self.wh.record_task(self.run_id, res)

        results = dag.run(max_workers=self.cfg.max_workers, on_task_end=record)
        status = "success" if all(r.status == "success" for r in results.values()) else "failed"
        summary = {
            "run_id": self.run_id,
            "status": status,
            "tasks": {n: {"status": r.status, "seconds": r.duration, "error": r.error} for n, r in results.items()},
        }
        self.wh.finish_run(self.run_id, status, summary)
        self._print_summary(results, status)
        if status != "success":
            self._alert(summary)
        return {"status": status, "run_id": self.run_id, "results": results}

    def _print_summary(self, results: dict[str, TaskResult], status: str) -> None:
        log.info("-" * 72)
        for name, r in results.items():
            extra = ""
            if isinstance(r.output, dict) and "extracted" in r.output:
                o = r.output
                extra = f"extracted={o['extracted']} new={o['loaded']} updated={o['updated']} quarantined={o['quarantined']}"
            elif r.error:
                extra = r.error[:80]
            log.info("%-34s %-8s %6.2fs  %s", name, r.status.upper(), r.duration, extra)
        log.info("run %s finished: %s", self.run_id, status.upper())

    def _alert(self, summary: dict) -> None:
        webhook = os.getenv(self.cfg.alerts.get("slack_webhook_env", "SLACK_WEBHOOK_URL"), "")
        if not webhook:
            return
        failed = [n for n, t in summary["tasks"].items() if t["status"] != "success"]
        text = f":rotating_light: *{self.cfg.project}* run `{self.run_id}` failed ({self.cfg.environment}). Tasks: {', '.join(failed)}"
        try:
            requests.post(webhook, json={"text": text}, timeout=10)
        except requests.RequestException as exc:  # alerting must never mask the real failure
            log.warning("could not send Slack alert: %s", exc)

    def close(self) -> None:
        self.wh.close()
