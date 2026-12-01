"""Configuration loading with ``${ENV_VAR:default}`` interpolation.

Everything that differs between companies or environments (API endpoints,
credentials, storage locations, cleaning rules, quality checks) lives in YAML,
so onboarding a new data source is a config change, not a code change.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?\}")


class ConfigError(ValueError):
    """Raised when the pipeline configuration is invalid."""


def _interpolate(value: Any) -> Any:
    if isinstance(value, str):

        def repl(match: re.Match) -> str:
            name, default = match.group(1), match.group(2)
            resolved = os.getenv(name, default)
            if resolved is None:
                raise ConfigError(f"environment variable {name} is not set and has no default")
            return resolved

        return _ENV_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: _interpolate(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate(v) for v in value]
    return value


def load_yaml(path: str | Path) -> dict:
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"config file not found: {path}")
    with path.open(encoding="utf-8") as fh:
        return _interpolate(yaml.safe_load(fh) or {})


@dataclass
class SourceConfig:
    name: str
    type: str
    target: str
    primary_key: list[str]
    options: dict = field(default_factory=dict)
    contract: dict = field(default_factory=dict)
    children: list[dict] = field(default_factory=list)
    enabled: bool = True


@dataclass
class PipelineConfig:
    project: str
    environment: str
    lake_root: str
    lake_storage_options: dict
    warehouse_path: str
    models_dir: str
    quality_file: str
    sources: list[SourceConfig]
    snapshots: list[dict]
    publish: dict
    alerts: dict
    max_workers: int = 4
    base_dir: Path = field(default_factory=Path.cwd)

    @classmethod
    def from_file(cls, path: str | Path) -> PipelineConfig:
        raw = load_yaml(path)
        base_dir = Path(path).resolve().parent.parent  # config/ lives in the project root

        def resolve(p: str) -> str:
            if "://" in p or Path(p).is_absolute():
                return p
            return str((base_dir / p).resolve())

        sources = []
        seen = set()
        for src in raw.get("sources", []):
            for key in ("name", "type", "target", "primary_key"):
                if key not in src:
                    raise ConfigError(f"source {src.get('name', '?')} is missing required key '{key}'")
            if src["name"] in seen:
                raise ConfigError(f"duplicate source name: {src['name']}")
            seen.add(src["name"])
            if src["type"] not in ("rest_api", "file"):
                raise ConfigError(f"source {src['name']}: unsupported type {src['type']}")
            options = {
                k: v
                for k, v in src.items()
                if k not in ("name", "type", "target", "primary_key", "contract", "children", "enabled")
            }
            if src["type"] == "file":
                options["path"] = resolve(options["path"])
            sources.append(
                SourceConfig(
                    name=src["name"],
                    type=src["type"],
                    target=src["target"],
                    primary_key=list(src["primary_key"]),
                    options=options,
                    contract=src.get("contract", {}),
                    children=src.get("children", []),
                    enabled=str(src.get("enabled", True)).lower() not in ("false", "0", "no"),
                )
            )

        lake = raw.get("lake", {})
        storage_options = {k: v for k, v in (lake.get("storage_options") or {}).items() if v not in (None, "")}
        return cls(
            project=raw.get("project", "datapulse"),
            environment=raw.get("environment", "dev"),
            lake_root=resolve(lake.get("root", "./data/lake")),
            lake_storage_options=storage_options,
            warehouse_path=resolve(raw.get("warehouse", {}).get("path", "./data/warehouse/datapulse.duckdb")),
            models_dir=resolve(raw.get("models_dir", "./sql")),
            quality_file=resolve(raw.get("quality_file", "./config/quality.yml")),
            sources=sources,
            snapshots=raw.get("snapshots", []),
            publish=raw.get("publish", {}),
            alerts=raw.get("alerts", {}),
            max_workers=int(raw.get("max_workers", 4)),
            base_dir=base_dir,
        )

    def source(self, name: str) -> SourceConfig:
        for s in self.sources:
            if s.name == name:
                return s
        raise ConfigError(f"unknown source: {name}")
