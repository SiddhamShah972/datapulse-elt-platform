"""A lightweight, dbt-style SQL model runner.

* every ``.sql`` file under ``sql/<schema>/`` is a model named after the file
* ``{{ ref('model') }}`` declares a dependency and resolves to ``schema.model``
* ``{{ source('raw', 'orders') }}`` points at a loaded raw table
* ``{{ var('as_of_date') }}`` injects run variables
* ``-- materialized: table|view`` controls materialisation
  (defaults: ``staging`` -> view, everything else -> table)

Models run in topological order, so adding a model is just adding a file.
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

from datapulse.warehouse.duckdb_warehouse import Warehouse, ident

log = logging.getLogger(__name__)

REF_RE = re.compile(r"\{\{\s*ref\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)\s*\}\}")
SOURCE_RE = re.compile(r"\{\{\s*source\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*,\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)\s*\}\}")
VAR_RE = re.compile(r"\{\{\s*var\(\s*['\"]([A-Za-z0-9_]+)['\"]\s*\)\s*\}\}")
MAT_RE = re.compile(r"--\s*materialized\s*:\s*(table|view)", re.IGNORECASE)


@dataclass
class Model:
    name: str
    schema: str
    path: Path
    sql: str
    materialized: str
    refs: set[str] = field(default_factory=set)
    sources: set[tuple[str, str]] = field(default_factory=set)

    @property
    def fq_name(self) -> str:
        return f"{self.schema}.{self.name}"


class SqlModelRunner:
    def __init__(self, models_dir: str | Path, warehouse: Warehouse, variables: dict | None = None):
        self.models_dir = Path(models_dir)
        self.wh = warehouse
        self.vars = variables or {}
        self.models = self.discover()

    def discover(self) -> dict[str, Model]:
        models: dict[str, Model] = {}
        for path in sorted(self.models_dir.glob("*/*.sql")):
            schema = ident(path.parent.name)
            name = ident(path.stem)
            if name in models:
                raise ValueError(f"duplicate model name {name} ({path} and {models[name].path})")
            sql = path.read_text(encoding="utf-8")
            mat = MAT_RE.search(sql)
            models[name] = Model(
                name=name,
                schema=schema,
                path=path,
                sql=sql,
                materialized=mat.group(1).lower() if mat else ("view" if schema == "staging" else "table"),
                refs=set(REF_RE.findall(sql)),
                sources=set(SOURCE_RE.findall(sql)),
            )
        for m in models.values():
            missing = m.refs - models.keys()
            if missing:
                raise ValueError(f"model {m.name} references unknown model(s): {', '.join(sorted(missing))}")
        return models

    def order(self, select: list[str] | None = None) -> list[Model]:
        graph = {name: m.refs for name, m in self.models.items()}
        try:
            ordered = list(TopologicalSorter(graph).static_order())
        except CycleError as exc:
            raise ValueError(f"circular model dependency: {exc.args[1]}") from exc
        if select:
            wanted = set()
            stack = list(select)
            while stack:  # selected models plus everything upstream of them
                name = stack.pop()
                if name not in self.models:
                    raise ValueError(f"unknown model: {name}")
                if name not in wanted:
                    wanted.add(name)
                    stack.extend(self.models[name].refs)
            ordered = [n for n in ordered if n in wanted]
        return [self.models[n] for n in ordered]

    def render(self, model: Model) -> str:
        sql = REF_RE.sub(lambda m: self.models[m.group(1)].fq_name, model.sql)
        sql = SOURCE_RE.sub(lambda m: f"{ident(m.group(1))}.{ident(m.group(2))}", sql)

        def var(m: re.Match) -> str:
            key = m.group(1)
            if key not in self.vars:
                raise ValueError(f"model {model.name}: undefined var '{key}'")
            return "'" + str(self.vars[key]).replace("'", "''") + "'"

        sql = VAR_RE.sub(var, sql)
        return sql.strip().rstrip(";")

    def run(self, select: list[str] | None = None) -> list[dict]:
        results = []
        for model in self.order(select):
            started = time.perf_counter()
            body = self.render(model)
            kind = model.materialized.upper()
            existing = self.wh.scalar(
                "SELECT table_type FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                [model.schema, model.name],
            )
            existing_kind = {"BASE TABLE": "TABLE", "VIEW": "VIEW"}.get(existing or "")
            if existing_kind and existing_kind != kind:  # materialisation changed
                self.wh.execute(f"DROP {existing_kind} {model.fq_name}")
            self.wh.execute(f"CREATE OR REPLACE {kind} {model.fq_name} AS\n{body}")
            rows = self.wh.scalar(f"SELECT count(*) FROM {model.fq_name}")
            elapsed = round(time.perf_counter() - started, 3)
            log.info("model %-32s %-5s %8s rows  %.2fs", model.fq_name, model.materialized, rows, elapsed)
            results.append({"model": model.fq_name, "materialized": model.materialized, "rows": rows, "seconds": elapsed})
        return results

    def lineage(self) -> dict[str, dict]:
        return {
            m.fq_name: {
                "depends_on": sorted(self.models[r].fq_name for r in m.refs),
                "sources": sorted(f"{s}.{t}" for s, t in m.sources),
                "materialized": m.materialized,
            }
            for m in self.order()
        }
