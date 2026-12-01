"""DuckDB-backed analytical warehouse.

Schemas
-------
raw        cleaned source tables, upserted by primary key (idempotent loads)
snapshots  SCD Type-2 history tables (slowly changing dimensions)
staging    light-weight SQL views over raw
marts      business-facing fact / dimension / KPI tables
meta       operational metadata: runs, tasks, watermarks, file manifest,
           quarantine (dead-letter) and data-quality results

DuckDB is a zero-ops columnar engine that reads/writes Parquet on S3 natively,
so the same SQL scales from a laptop to MotherDuck or is portable to
Snowflake/BigQuery/Redshift with minimal dialect changes.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

log = logging.getLogger(__name__)
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

META_DDL = [
    "CREATE SCHEMA IF NOT EXISTS raw",
    "CREATE SCHEMA IF NOT EXISTS snapshots",
    "CREATE SCHEMA IF NOT EXISTS staging",
    "CREATE SCHEMA IF NOT EXISTS marts",
    "CREATE SCHEMA IF NOT EXISTS meta",
    """CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
        run_id VARCHAR PRIMARY KEY, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
        status VARCHAR, environment VARCHAR, as_of_date DATE, full_refresh BOOLEAN, summary JSON)""",
    """CREATE TABLE IF NOT EXISTS meta.task_runs (
        run_id VARCHAR, task VARCHAR, status VARCHAR, attempts INTEGER, started_at TIMESTAMPTZ,
        finished_at TIMESTAMPTZ, duration_s DOUBLE, metrics JSON, error VARCHAR)""",
    """CREATE TABLE IF NOT EXISTS meta.watermarks (
        source VARCHAR PRIMARY KEY, cursor_field VARCHAR, value VARCHAR, updated_at TIMESTAMPTZ)""",
    """CREATE TABLE IF NOT EXISTS meta.file_manifest (
        source VARCHAR, file_name VARCHAR, sha256 VARCHAR, size_bytes BIGINT, records BIGINT,
        run_id VARCHAR, processed_at TIMESTAMPTZ)""",
    """CREATE TABLE IF NOT EXISTS meta.quarantine (
        source VARCHAR, run_id VARCHAR, reason VARCHAR, record VARCHAR, quarantined_at TIMESTAMPTZ)""",
    """CREATE TABLE IF NOT EXISTS meta.dq_results (
        run_id VARCHAR, table_name VARCHAR, check_name VARCHAR, check_type VARCHAR, severity VARCHAR,
        status VARCHAR, failing_rows BIGINT, details VARCHAR, checked_at TIMESTAMPTZ)""",
]


def ident(name: str) -> str:
    """Validate an identifier (schema/table/column) to keep generated SQL injection-safe."""
    if not _IDENT.match(name):
        raise ValueError(f"invalid SQL identifier: {name!r}")
    return name


def qualified(name: str, default_schema: str = "raw") -> str:
    schema, _, table = name.rpartition(".")
    return f"{ident(schema or default_schema)}.{ident(table)}"


class Warehouse:
    def __init__(self, path: str):
        if path != ":memory:" and "://" not in path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.con = duckdb.connect(path)
        self._lock = threading.RLock()
        with self._lock:
            try:  # deterministic date boundaries regardless of the host's timezone
                self.con.execute("SET TimeZone = 'UTC'")
            except duckdb.Error:  # pragma: no cover - ICU extension unavailable
                log.debug("could not set DuckDB timezone to UTC")
            for ddl in META_DDL:
                self.con.execute(ddl)

    def close(self) -> None:
        self.con.close()

    # ------------------------------------------------------------------ basics
    def execute(self, sql: str, params: list | None = None) -> list[tuple]:
        """Run a statement and fully consume its result (DuckDB forbids interleaving open results)."""
        with self._lock:
            return self.con.execute(sql, params or []).fetchall()

    def _x(self, sql: str, params: list | None = None) -> list[tuple]:
        """Execute on the shared connection (caller holds the lock) and consume the result."""
        return self.con.execute(sql, params or []).fetchall()

    def query_arrow(self, sql: str):
        with self._lock:
            rel = self.con.sql(sql)
            for method in ("to_arrow_table", "fetch_arrow_table", "arrow"):  # DuckDB 1.x / 2.x
                if hasattr(rel, method):
                    table = getattr(rel, method)()
                    return table.read_all() if hasattr(table, "read_all") else table
            raise RuntimeError("this DuckDB version exposes no Arrow export")

    def query_df(self, sql: str, params: list | None = None) -> pd.DataFrame:
        with self._lock:
            return self.con.execute(sql, params or []).df()

    def scalar(self, sql: str, params: list | None = None):
        with self._lock:
            rows = self.con.execute(sql, params or []).fetchall()
            return rows[0][0] if rows else None

    def table_exists(self, fq_name: str) -> bool:
        schema, table = qualified(fq_name).split(".")
        return bool(
            self.scalar(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                [schema, table],
            )
        )

    def columns(self, fq_name: str) -> dict[str, str]:
        schema, table = qualified(fq_name).split(".")
        rows = self.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            [schema, table],
        )
        return {r[0]: r[1] for r in rows}

    # ------------------------------------------------------------------ loads
    def upsert(self, df: pd.DataFrame, table: str, keys: list[str], run_id: str) -> dict:
        """Idempotent MERGE by primary key with automatic schema evolution."""
        if df.empty:
            return {"inserted": 0, "updated": 0}
        fq = qualified(table)
        for k in keys:
            ident(k)
            if k not in df.columns:
                raise ValueError(f"primary key column {k} missing from data for {fq}")
        df = df.copy()
        df["_run_id"] = run_id
        df["_loaded_at"] = datetime.now(timezone.utc)
        with self._lock:
            self.con.register("_incoming", df)
            try:
                if not self.table_exists(fq):
                    self._x(f"CREATE TABLE {fq} AS SELECT * FROM _incoming")
                    return {"inserted": len(df), "updated": 0}
                existing = self.columns(fq)
                incoming_types = {r[0]: r[1] for r in self._x("DESCRIBE SELECT * FROM _incoming")}
                for col, dtype in incoming_types.items():
                    if col not in existing:
                        log.warning("schema evolution: adding column %s %s to %s", col, dtype, fq)
                        self._x(f'ALTER TABLE {fq} ADD COLUMN "{ident(col)}" {dtype}')
                join = " AND ".join(f't."{k}" IS NOT DISTINCT FROM i."{k}"' for k in keys)
                updated = self._x(f"SELECT count(*) FROM {fq} t WHERE EXISTS (SELECT 1 FROM _incoming i WHERE {join})")[0][0]
                self._x("BEGIN TRANSACTION")
                try:
                    self._x(f"DELETE FROM {fq} t WHERE EXISTS (SELECT 1 FROM _incoming i WHERE {join})")
                    self._x(f"INSERT INTO {fq} BY NAME SELECT * FROM _incoming")
                    self._x("COMMIT")
                except Exception:
                    self._x("ROLLBACK")
                    raise
                return {"inserted": len(df) - updated, "updated": updated}
            finally:
                self.con.unregister("_incoming")

    def append(self, df: pd.DataFrame, table: str) -> int:
        if df.empty:
            return 0
        fq = qualified(table, "meta")
        with self._lock:
            self.con.register("_append", df)
            try:
                self._x(f"INSERT INTO {fq} BY NAME SELECT * FROM _append")
            finally:
                self.con.unregister("_append")
        return len(df)

    # --------------------------------------------------------------- SCD2
    def snapshot_scd2(
        self,
        name: str,
        source_table: str,
        unique_key: str,
        check_cols: list[str],
        columns: list[str] | None = None,
        updated_at: str | None = None,
    ) -> dict:
        """Maintain a Type-2 slowly changing dimension (full history with validity ranges)."""
        src = qualified(source_table)
        snap = qualified(name, "snapshots")
        key = ident(unique_key)
        cols = list(dict.fromkeys([key, *(columns or []), *check_cols, *([updated_at] if updated_at else [])]))
        col_sql = ", ".join(f'"{ident(c)}"' for c in cols)
        hash_sql = (
            "md5(concat_ws('||', " + ", ".join(f"coalesce(CAST(\"{ident(c)}\" AS VARCHAR), '<null>')" for c in check_cols) + "))"
        )
        ts_expr = f'CAST("{ident(updated_at)}" AS TIMESTAMPTZ)' if updated_at else "now()"
        with self._lock:
            self._x(
                f"CREATE TABLE IF NOT EXISTS {snap} AS SELECT {col_sql}, '' AS _hash, "
                f"CAST(NULL AS TIMESTAMPTZ) AS valid_from, CAST(NULL AS TIMESTAMPTZ) AS valid_to, "
                f"TRUE AS is_current FROM {src} WHERE FALSE"
            )
            self._x("BEGIN TRANSACTION")
            try:
                self._x(
                    f"CREATE OR REPLACE TEMP TABLE _snap_src AS SELECT {col_sql}, {hash_sql} AS _hash, "
                    f"{ts_expr} AS _ts FROM {src}"
                )
                changed = self._x(
                    f'SELECT count(*) FROM {snap} s JOIN _snap_src n ON s."{key}" = n."{key}" '
                    f"WHERE s.is_current AND s._hash <> n._hash"
                )[0][0]
                self._x(
                    f"UPDATE {snap} SET valid_to = n._ts, is_current = FALSE FROM _snap_src n "
                    f'WHERE {snap}."{key}" = n."{key}" AND {snap}.is_current AND {snap}._hash <> n._hash'
                )
                inserted = self._x(
                    f"INSERT INTO {snap} SELECT {', '.join('n.' + chr(34) + c + chr(34) for c in cols)}, n._hash, "
                    f"n._ts, NULL, TRUE FROM _snap_src n WHERE NOT EXISTS "
                    f'(SELECT 1 FROM {snap} s WHERE s."{key}" = n."{key}" AND s.is_current)'
                )[0][0]
                self._x("COMMIT")
            except Exception:
                self._x("ROLLBACK")
                raise
            finally:
                self._x("DROP TABLE IF EXISTS _snap_src")
        return {"new_versions": int(inserted), "changed_records": int(changed)}

    # ------------------------------------------------------------- metadata
    def get_watermark(self, source: str) -> str | None:
        return self.scalar("SELECT value FROM meta.watermarks WHERE source = ?", [source])

    def set_watermark(self, source: str, cursor_field: str, value: str) -> None:
        self.execute("INSERT OR REPLACE INTO meta.watermarks VALUES (?, ?, ?, now())", [source, cursor_field, value])

    def processed_hashes(self, source: str) -> set[str]:
        rows = self.execute("SELECT sha256 FROM meta.file_manifest WHERE source = ?", [source])
        return {r[0] for r in rows}

    def record_file(self, source: str, name: str, sha256: str, size: int, records: int, run_id: str) -> None:
        self.execute(
            "INSERT INTO meta.file_manifest VALUES (?, ?, ?, ?, ?, ?, now())", [source, name, sha256, size, records, run_id]
        )

    def start_run(self, run_id: str, environment: str, as_of: str, full_refresh: bool) -> None:
        self.execute(
            "INSERT INTO meta.pipeline_runs VALUES (?, now(), NULL, 'running', ?, ?, ?, NULL)",
            [run_id, environment, as_of, full_refresh],
        )

    def finish_run(self, run_id: str, status: str, summary: dict) -> None:
        self.execute(
            "UPDATE meta.pipeline_runs SET finished_at = now(), status = ?, summary = ? WHERE run_id = ?",
            [status, json.dumps(summary, default=str), run_id],
        )

    def record_task(self, run_id: str, result) -> None:
        self.execute(
            "INSERT INTO meta.task_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                result.name,
                result.status,
                result.attempts,
                result.started_at,
                result.finished_at,
                result.duration,
                json.dumps(result.output if isinstance(result.output, dict) else {}, default=str),
                result.error,
            ],
        )

    def reset_source(self, source: str) -> None:
        self.execute("DELETE FROM meta.watermarks WHERE source = ?", [source])
        self.execute("DELETE FROM meta.file_manifest WHERE source = ?", [source])
