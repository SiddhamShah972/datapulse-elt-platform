"""Landing-zone file ingestion (CSV, JSON, JSON Lines, Parquet, Excel).

Works against a local folder or any fsspec-supported object store
(``s3://``, ``gs://``, ``abfs://``). Every file is fingerprinted with SHA-256
so re-delivered or already-processed files are skipped automatically.
"""

from __future__ import annotations

import fnmatch
import hashlib
import io
import json
import logging
from dataclasses import dataclass

import fsspec
import pandas as pd

from datapulse.config import SourceConfig

log = logging.getLogger(__name__)


@dataclass
class LandedFile:
    path: str
    name: str
    sha256: str
    size: int
    records: list[dict]


class FileExtractor:
    def __init__(self, source: SourceConfig, processed_hashes: set[str] | None = None, storage_options: dict | None = None):
        self.source = source
        self.opts = source.options
        self.processed = processed_hashes or set()
        self.fs, self.root = fsspec.core.url_to_fs(self.opts["path"], **(storage_options or {}))
        self.stats = {"files_found": 0, "files_skipped": 0, "files_processed": 0, "records": 0}

    def _list(self) -> list[str]:
        if not self.fs.exists(self.root):
            log.warning("%s: landing path %s does not exist", self.source.name, self.root)
            return []
        pattern = self.opts.get("pattern", "*")
        files = [p for p in self.fs.ls(self.root, detail=False) if fnmatch.fnmatch(p.rsplit("/", 1)[-1], pattern)]
        return sorted(f for f in files if self.fs.isfile(f))

    def _read(self, raw: bytes, name: str) -> list[dict]:
        fmt = self.opts.get("format") or name.rsplit(".", 1)[-1].lower()
        read_opts = self.opts.get("read_options", {})
        if fmt == "csv":
            # read everything as text: typing is the cleaning layer's job
            df = pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False, **read_opts)
        elif fmt in ("xlsx", "xls", "excel"):
            df = pd.read_excel(io.BytesIO(raw), dtype=str, **read_opts)
        elif fmt == "parquet":
            df = pd.read_parquet(io.BytesIO(raw))
        elif fmt == "jsonl":
            return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]
        elif fmt == "json":
            data = json.loads(raw)
            return data if isinstance(data, list) else data.get(self.opts.get("data_field", "data"), [])
        else:
            raise ValueError(f"{self.source.name}: unsupported file format {fmt}")
        df = df.astype(object).where(pd.notna(df), None)
        return df.to_dict(orient="records")

    def extract(self) -> list[LandedFile]:
        out = []
        for path in self._list():
            self.stats["files_found"] += 1
            with self.fs.open(path, "rb") as fh:
                raw = fh.read()
            digest = hashlib.sha256(raw).hexdigest()
            if digest in self.processed:
                self.stats["files_skipped"] += 1
                continue
            records = self._read(raw, path)
            self.stats["files_processed"] += 1
            self.stats["records"] += len(records)
            out.append(LandedFile(path=path, name=path.rsplit("/", 1)[-1], sha256=digest, size=len(raw), records=records))
        log.info(
            "%s: %d files found, %d new, %d already processed, %d records",
            self.source.name,
            self.stats["files_found"],
            self.stats["files_processed"],
            self.stats["files_skipped"],
            self.stats["records"],
        )
        return out
