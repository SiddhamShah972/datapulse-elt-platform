"""Command-line interface.

datapulse run        run the pipeline (all stages or a subset)
datapulse demo       self-contained demo: mock API + two incremental runs + report
datapulse mock-api   serve the mock SaaS API
datapulse seed-files write sample ERP / marketing exports to the landing zone
datapulse report     print headline KPIs from the marts
datapulse lineage    print the model dependency graph
datapulse status     show recent runs, data-quality results and quarantine stats
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import sys
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path

from datapulse.config import PipelineConfig
from datapulse.logging_utils import setup_logging

log = logging.getLogger("datapulse")
DEFAULT_CONFIG = os.getenv("DP_CONFIG", "config/pipeline.yml")


# ------------------------------------------------------------------- helpers
def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class MockApiServer:
    """Runs the mock SaaS API in a background thread (used by `demo` and tests)."""

    def __init__(self, as_of: datetime | None = None, fail_rate: float = 0.05, port: int | None = None):
        import uvicorn

        from mock_api.app import create_app

        self.app = create_app(as_of=as_of, fail_rate=fail_rate)
        self.port = port or _free_port()
        self.server = uvicorn.Server(uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning"))
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def set_as_of(self, as_of: datetime) -> None:
        self.app.state.as_of = as_of

    def __enter__(self) -> MockApiServer:
        self.thread.start()
        deadline = time.time() + 20
        while not self.server.started:
            if time.time() > deadline:
                raise RuntimeError("mock API failed to start")
            time.sleep(0.05)
        return self

    def __exit__(self, *exc) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)


def _parse_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


# ------------------------------------------------------------------ commands
def cmd_run(args: argparse.Namespace) -> int:
    from datapulse.orchestration.pipeline import Pipeline

    cfg = PipelineConfig.from_file(args.config)
    if args.workers:
        cfg.max_workers = args.workers
    pipeline = Pipeline(
        cfg,
        as_of=_parse_date(args.as_of),
        stages=args.stages.split(",") if args.stages else None,
        full_refresh=args.full_refresh,
        sources=args.sources.split(",") if args.sources else None,
    )
    try:
        result = pipeline.run()
    finally:
        pipeline.close()
    return 0 if result["status"] == "success" else 1


def cmd_demo(args: argparse.Namespace) -> int:
    from datapulse.orchestration.pipeline import Pipeline
    from mock_api.generator import write_landing_files

    cfg = PipelineConfig.from_file(args.config)
    for src in cfg.sources:
        if src.type == "file" and not any(Path(src.options["path"]).glob("*")):
            write_landing_files(Path(src.options["path"]).parent)
            break
    if not args.keep_warehouse:
        Path(cfg.warehouse_path).unlink(missing_ok=True)
        Path(cfg.warehouse_path + ".wal").unlink(missing_ok=True)

    runs = [
        (datetime(2026, 10, 31, 23, 59, tzinfo=timezone.utc), "initial full load (state of the source systems on 2026-10-31)"),
        (
            datetime(2026, 11, 30, 23, 59, tzinfo=timezone.utc),
            "incremental load (one month later: new orders, payments, customer changes)",
        ),
    ]
    with MockApiServer(as_of=runs[0][0], fail_rate=args.fail_rate) as api:
        os.environ["SAAS_API_URL"] = api.url
        cfg = PipelineConfig.from_file(args.config)  # re-read so the API URL resolves to the mock server
        log.info("mock SaaS API running at %s (random 429 rate %.0f%%)", api.url, args.fail_rate * 100)
        for as_of, label in runs:
            api.set_as_of(as_of)
            log.info("=" * 72)
            log.info("DEMO RUN: %s", label)
            log.info("=" * 72)
            pipeline = Pipeline(cfg, as_of=as_of.date())
            try:
                result = pipeline.run()
            finally:
                pipeline.close()
            if result["status"] != "success":
                return 1
    args.limit = 5
    return cmd_report(args)


def cmd_mock_api(args: argparse.Namespace) -> int:
    import uvicorn

    from mock_api.app import create_app

    as_of = datetime.fromisoformat(args.as_of).replace(tzinfo=timezone.utc) if args.as_of else None
    uvicorn.run(create_app(as_of=as_of, fail_rate=args.fail_rate), host=args.host, port=args.port)
    return 0


def cmd_seed_files(args: argparse.Namespace) -> int:
    from mock_api.generator import write_landing_files

    for path in write_landing_files(args.out):
        print(f"wrote {path}")
    return 0


def _print_table(title: str, df) -> None:
    print(f"\n{title}\n" + "-" * len(title))
    print(df.to_string(index=False) if not df.empty else "(no rows)")


def cmd_report(args: argparse.Namespace) -> int:
    from datapulse.warehouse.duckdb_warehouse import Warehouse

    cfg = PipelineConfig.from_file(args.config)
    wh = Warehouse(cfg.warehouse_path)
    try:
        if not wh.table_exists("marts.mart_daily_revenue"):
            print("No marts found - run `datapulse run` first.")
            return 1
        _print_table(
            "Monthly revenue (USD, last 6 months)",
            wh.query_df("""
            SELECT strftime(order_date, '%Y-%m') AS month, CAST(sum(orders) AS INTEGER) AS orders,
                   round(sum(net_revenue_usd), 0) AS net_revenue_usd, CAST(sum(new_customers) AS INTEGER) AS new_customers
            FROM marts.mart_daily_revenue GROUP BY 1 ORDER BY 1 DESC LIMIT 6"""),
        )
        _print_table(
            "Accounts receivable ageing (USD)",
            wh.query_df("""
            SELECT ageing_bucket, count(*) AS open_invoices, round(sum(balance_usd), 0) AS outstanding_usd
            FROM marts.mart_ar_aging GROUP BY 1 ORDER BY min(days_overdue)"""),
        )
        _print_table(
            f"Top {args.limit} customers by lifetime value",
            wh.query_df(f"""
            SELECT customer_id, full_name, country, segment, total_orders,
                   round(lifetime_value_usd, 0) AS ltv_usd, rfm_segment
            FROM marts.mart_customer_ltv ORDER BY lifetime_value_usd DESC LIMIT {int(args.limit)}"""),
        )
        _print_table(
            "Marketing efficiency (last 3 months)",
            wh.query_df("""
            SELECT strftime(month, '%Y-%m') AS month, channel, round(spend_usd, 0) AS spend_usd,
                   new_customers, round(cac_usd, 0) AS cac_usd, round(first_90d_revenue_usd / nullif(spend_usd, 0), 2) AS roas_90d
            FROM marts.mart_marketing_roi
            WHERE month >= (SELECT max(month) FROM marts.mart_marketing_roi) - INTERVAL 2 MONTH
            ORDER BY month DESC, spend_usd DESC"""),
        )
        _print_table(
            "Customer dimension history (SCD Type 2)",
            wh.query_df("""
            SELECT count(*) AS versions, count(DISTINCT customer_id) AS customers,
                   count(*) FILTER (WHERE NOT is_current) AS historical_versions
            FROM marts.dim_customer"""),
        )
    finally:
        wh.close()
    return 0


def cmd_lineage(args: argparse.Namespace) -> int:
    from datapulse.transform.sql_runner import SqlModelRunner
    from datapulse.warehouse.duckdb_warehouse import Warehouse

    cfg = PipelineConfig.from_file(args.config)
    runner = SqlModelRunner(cfg.models_dir, Warehouse(":memory:"), {"as_of_date": date.today().isoformat()})
    lineage = runner.lineage()
    if args.json:
        print(json.dumps(lineage, indent=2))
        return 0
    for model, info in lineage.items():
        upstream = info["depends_on"] + info["sources"]
        print(f"{model:<36} <- {', '.join(upstream) if upstream else '(none)'}")
    return 0


def cmd_dashboard(args: argparse.Namespace) -> int:
    from datapulse.dashboard import build_dashboard

    cfg = PipelineConfig.from_file(args.config)
    path = build_dashboard(cfg.warehouse_path, args.out, args.repo_url)
    print(f"dashboard written to {path}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    from datapulse.warehouse.duckdb_warehouse import Warehouse

    cfg = PipelineConfig.from_file(args.config)
    wh = Warehouse(cfg.warehouse_path)
    try:
        _print_table(
            "Recent runs",
            wh.query_df("""
            SELECT run_id, status, as_of_date, round(epoch(finished_at - started_at), 1) AS seconds
            FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 5"""),
        )
        _print_table("Watermarks", wh.query_df("SELECT source, cursor_field, value FROM meta.watermarks ORDER BY 1"))
        _print_table(
            "Quarantined rows by reason (all runs)",
            wh.query_df("""
            SELECT source, reason, count(*) AS rows FROM meta.quarantine GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 15"""),
        )
        _print_table(
            "Latest data-quality results (non-passing)",
            wh.query_df("""
            SELECT table_name, check_name, severity, status, failing_rows FROM meta.dq_results
            WHERE run_id = (SELECT max(run_id) FROM meta.dq_results) AND status <> 'pass'"""),
        )
    finally:
        wh.close()
    return 0


# ---------------------------------------------------------------------- main
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="datapulse", description="Config-driven ELT data platform")
    p.add_argument("--config", default=DEFAULT_CONFIG, help="path to pipeline.yml")
    p.add_argument("--log-level", default=None)
    sub = p.add_subparsers(dest="command", required=True)

    r = sub.add_parser("run", help="run the pipeline")
    r.add_argument("--stages", help="comma-separated subset of: extract,snapshot,transform,quality,publish")
    r.add_argument("--sources", help="comma-separated source names to extract")
    r.add_argument("--as-of", help="business date (YYYY-MM-DD) used for ageing/freshness; default today")
    r.add_argument("--full-refresh", action="store_true", help="ignore watermarks and the file manifest")
    r.add_argument("--workers", type=int, help="parallel extraction workers")
    r.set_defaults(func=cmd_run)

    d = sub.add_parser("demo", help="run an end-to-end demo against the bundled mock API")
    d.add_argument("--fail-rate", type=float, default=0.05, help="share of API calls that return HTTP 429")
    d.add_argument("--keep-warehouse", action="store_true", help="do not reset the warehouse before the demo")
    d.set_defaults(func=cmd_demo)

    m = sub.add_parser("mock-api", help="serve the mock SaaS API")
    m.add_argument("--host", default="0.0.0.0")
    m.add_argument("--port", type=int, default=8000)
    m.add_argument("--as-of", help="point-in-time state, e.g. 2026-10-31T23:59:00")
    m.add_argument("--fail-rate", type=float, default=0.05)
    m.set_defaults(func=cmd_mock_api)

    s = sub.add_parser("seed-files", help="write sample landing-zone files")
    s.add_argument("--out", default="data/landing")
    s.set_defaults(func=cmd_seed_files)

    rep = sub.add_parser("report", help="print headline KPIs")
    rep.add_argument("--limit", type=int, default=10)
    rep.set_defaults(func=cmd_report)

    lin = sub.add_parser("lineage", help="print model lineage")
    lin.add_argument("--json", action="store_true")
    lin.set_defaults(func=cmd_lineage)

    db = sub.add_parser("dashboard", help="build a static HTML dashboard from the marts")
    db.add_argument("--out", default="site")
    db.add_argument("--repo-url", default="https://github.com/SiddhamShah972/datapulse-elt-platform")
    db.set_defaults(func=cmd_dashboard)

    st = sub.add_parser("status", help="show run history, watermarks, quarantine and DQ status")
    st.set_defaults(func=cmd_status)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    setup_logging(args.log_level)
    try:
        return args.func(args)
    except KeyboardInterrupt:  # pragma: no cover
        return 130
    except Exception as exc:
        log.error("%s: %s", type(exc).__name__, exc)
        if os.getenv("DP_DEBUG"):
            raise
        return 1


if __name__ == "__main__":
    sys.exit(main())
