"""Declarative data-quality checks (a small Great-Expectations / dbt-tests style engine).

Checks are defined in ``config/quality.yml`` and compiled to SQL that counts
*failing rows*. Results are stored in ``meta.dq_results`` for trend reporting;
any failed check with ``severity: error`` fails the pipeline run.

Supported check types:
``not_null``, ``unique``, ``accepted_values``, ``relationships``, ``range``,
``row_count``, ``freshness``, ``expression`` and ``custom_sql``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from datapulse.config import load_yaml
from datapulse.warehouse.duckdb_warehouse import Warehouse, ident, qualified

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    table: str
    name: str
    type: str
    severity: str
    status: str  # pass | warn | fail
    failing_rows: int
    details: str


def _lit(value) -> str:
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def compile_check(table: str, check: dict, ref_time: str | None = None) -> tuple[str, str]:
    """Return (check_name, sql) where the SQL yields the number of failing rows."""
    t = qualified(table)
    kind = check["type"]
    col = ident(check["column"]) if check.get("column") else None
    name = check.get("name") or f"{kind}" + (f"_{col}" if col else "")
    where = f" AND ({check['where']})" if check.get("where") else ""

    if kind == "not_null":
        sql = f'SELECT count(*) FROM {t} WHERE "{col}" IS NULL{where}'
    elif kind == "unique":
        cols = [ident(c) for c in check.get("columns", [col])]
        cl = ", ".join(f'"{c}"' for c in cols)
        sql = f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT {cl}, count(*) n FROM {t} WHERE 1=1{where} GROUP BY {cl} HAVING count(*) > 1)"
        if not check.get("name"):
            name = "unique_" + "_".join(cols)
    elif kind == "accepted_values":
        values = ", ".join(_lit(v) for v in check["values"])
        sql = f'SELECT count(*) FROM {t} WHERE "{col}" IS NOT NULL AND "{col}" NOT IN ({values}){where}'
    elif kind == "relationships":
        parent = qualified(check["to"])
        field = ident(check.get("field", col))
        sql = (
            f'SELECT count(*) FROM {t} c WHERE c."{col}" IS NOT NULL{where} '
            f'AND NOT EXISTS (SELECT 1 FROM {parent} p WHERE p."{field}" = c."{col}")'
        )
    elif kind == "range":
        conds = []
        if "min" in check:
            conds.append(f'"{col}" < {_lit(check["min"])}')
        if "max" in check:
            conds.append(f'"{col}" > {_lit(check["max"])}')
        sql = f"SELECT count(*) FROM {t} WHERE ({' OR '.join(conds)}){where}"
    elif kind == "row_count":
        lo, hi = check.get("min", 0), check.get("max")
        cond = f"n < {int(lo)}" + (f" OR n > {int(hi)}" if hi is not None else "")
        sql = f"SELECT CASE WHEN {cond} THEN 1 ELSE 0 END FROM (SELECT count(*) n FROM {t})"
    elif kind == "freshness":
        hours = float(check["max_age_hours"])
        ref = f"CAST({_lit(ref_time)} AS TIMESTAMPTZ)" if ref_time else "now()"
        sql = (
            f'SELECT CASE WHEN max("{col}") IS NULL OR CAST(max("{col}") AS TIMESTAMPTZ) < {ref} - INTERVAL {int(hours * 60)} MINUTE '
            f"THEN 1 ELSE 0 END FROM {t}"
        )
    elif kind == "expression":
        sql = f"SELECT count(*) FROM {t} WHERE NOT coalesce(({check['expr']}), FALSE){where}"
        name = check.get("name") or "expression"
    elif kind == "custom_sql":
        sql = check["sql"]
        name = check.get("name") or "custom_sql"
    else:
        raise ValueError(f"unknown check type: {kind}")
    return name, sql


class QualityRunner:
    def __init__(self, warehouse: Warehouse, quality_file: str, ref_time: str | None = None):
        self.wh = warehouse
        self.spec = load_yaml(quality_file)
        self.ref_time = ref_time

    def run(self, run_id: str, raise_on_error: bool = True) -> list[CheckResult]:
        results: list[CheckResult] = []
        for block in self.spec.get("checks", []):
            table = block["table"]
            if not self.wh.table_exists(table):
                results.append(CheckResult(table, "table_exists", "table_exists", "error", "fail", 1, "table missing"))
                continue
            for check in block.get("tests", []):
                severity = check.get("severity", "error")
                name, sql = compile_check(table, check, self.ref_time)
                try:
                    failing = int(self.wh.scalar(sql) or 0)
                    threshold = int(check.get("max_failing_rows", 0))
                    status = "pass" if failing <= threshold else ("fail" if severity == "error" else "warn")
                    details = check.get("description", "")
                except Exception as exc:  # broken check definitions are failures, not crashes
                    failing, status, details = -1, "fail", f"check errored: {exc}"
                results.append(CheckResult(table, name, check["type"], severity, status, failing, details))

        now = datetime.now(timezone.utc)
        self.wh.append(
            pd.DataFrame(
                [
                    {
                        "run_id": run_id,
                        "table_name": r.table,
                        "check_name": r.name,
                        "check_type": r.type,
                        "severity": r.severity,
                        "status": r.status,
                        "failing_rows": r.failing_rows,
                        "details": r.details,
                        "checked_at": now,
                    }
                    for r in results
                ]
            ),
            "meta.dq_results",
        )
        passed = sum(r.status == "pass" for r in results)
        warned = [r for r in results if r.status == "warn"]
        failed = [r for r in results if r.status == "fail"]
        log.info("data quality: %d passed, %d warnings, %d failed", passed, len(warned), len(failed))
        for r in warned:
            log.warning("DQ WARN  %s.%s -> %s failing rows", r.table, r.name, r.failing_rows)
        for r in failed:
            log.error("DQ FAIL  %s.%s -> %s failing rows %s", r.table, r.name, r.failing_rows, r.details)
        if failed and raise_on_error:
            raise DataQualityError(
                f"{len(failed)} data-quality check(s) failed: " + ", ".join(f"{r.table}.{r.name}" for r in failed)
            )
        return results
