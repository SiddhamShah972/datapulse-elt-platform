"""Medallion data lake (bronze / silver / gold) on local disk or cloud object storage.

The same code writes to ``./data/lake`` on a laptop and to ``s3://bucket/lake``
(AWS S3, MinIO, Cloudflare R2), ``gs://`` or ``abfs://`` in production; only
the ``lake.root`` setting changes.

Layout::

    bronze/<source>/ingest_date=YYYY-MM-DD/<run_id>.jsonl.gz   raw, as received
    silver/<table>/ingest_date=YYYY-MM-DD/<run_id>.parquet     cleaned + typed
    gold/<mart>/<mart>.parquet                                 business-ready marts
"""

from __future__ import annotations

import gzip
import json
import logging
from datetime import date, datetime

import fsspec
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger(__name__)


def _json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


class DataLake:
    def __init__(self, root: str, storage_options: dict | None = None):
        self.root_url = root.rstrip("/")
        self.fs, self.root = fsspec.core.url_to_fs(self.root_url, **(storage_options or {}))
        self.fs.makedirs(self.root, exist_ok=True)

    def _path(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *parts])

    def uri(self, path: str) -> str:
        protocol = self.fs.protocol[0] if isinstance(self.fs.protocol, (tuple, list)) else self.fs.protocol
        return path if protocol in ("file", "local") else f"{protocol}://{path}"

    def write_bronze(self, source: str, run_id: str, records: list[dict], ingest_date: date) -> str:
        directory = self._path("bronze", source, f"ingest_date={ingest_date.isoformat()}")
        self.fs.makedirs(directory, exist_ok=True)
        path = f"{directory}/{run_id}.jsonl.gz"
        payload = "\n".join(json.dumps(r, default=_json_default) for r in records).encode("utf-8")
        with self.fs.open(path, "wb") as fh:
            fh.write(gzip.compress(payload))
        return self.uri(path)

    def write_parquet(self, layer: str, table: str, df: pd.DataFrame, filename: str, partition: str | None = None) -> str:
        parts = [layer, table] + ([partition] if partition else [])
        directory = self._path(*parts)
        self.fs.makedirs(directory, exist_ok=True)
        path = f"{directory}/{filename}.parquet"
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path, filesystem=self.fs, compression="zstd")
        return self.uri(path)

    def write_arrow(self, layer: str, table: str, data: pa.Table, filename: str) -> str:
        directory = self._path(layer, table)
        self.fs.makedirs(directory, exist_ok=True)
        path = f"{directory}/{filename}.parquet"
        pq.write_table(data, path, filesystem=self.fs, compression="zstd")
        return self.uri(path)

    def read_bronze(self, source: str) -> list[dict]:
        """Replay helper: read every bronze file for a source (used for backfills/debugging)."""
        records = []
        for path in sorted(self.fs.glob(self._path("bronze", source, "*", "*.jsonl.gz"))):
            with self.fs.open(path, "rb") as fh:
                for line in gzip.decompress(fh.read()).decode("utf-8").splitlines():
                    if line:
                        records.append(json.loads(line))
        return records
