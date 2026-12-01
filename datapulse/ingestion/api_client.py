"""Generic, config-driven REST API extractor.

Handles the things every production API integration needs:

* authentication (bearer token, API-key header, basic auth)
* pagination strategies: ``page``, ``offset``, ``cursor`` and ``none``
* incremental extraction using a stored high-water mark
* retries with exponential backoff + jitter that honour ``Retry-After``
* client-side rate limiting so we stay inside vendor quotas
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from collections.abc import Iterator
from typing import Any

import requests

from datapulse.config import ConfigError, SourceConfig

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ExtractionError(RuntimeError):
    pass


class RateLimiter:
    """Simple thread-safe limiter enforcing a minimum gap between requests."""

    def __init__(self, requests_per_second: float | None):
        self.min_interval = 1.0 / requests_per_second if requests_per_second else 0.0
        self._last = 0.0
        self._lock = threading.Lock()

    def wait(self) -> None:
        if not self.min_interval:
            return
        with self._lock:
            delay = self._last + self.min_interval - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self._last = time.monotonic()


def _dig(payload: Any, path: str | None) -> Any:
    if not path:
        return payload
    for part in path.split("."):
        if payload is None:
            return None
        payload = payload.get(part) if isinstance(payload, dict) else None
    return payload


class RestApiExtractor:
    def __init__(
        self,
        source: SourceConfig,
        watermark: str | None = None,
        session: requests.Session | None = None,
    ):
        self.source = source
        self.opts = source.options
        if "base_url" not in self.opts or "endpoint" not in self.opts:
            raise ConfigError(f"source {source.name}: rest_api sources need base_url and endpoint")
        self.url = self.opts["base_url"].rstrip("/") + "/" + self.opts["endpoint"].lstrip("/")
        self.watermark = watermark
        self.session = session or requests.Session()
        self.timeout = float(self.opts.get("timeout", 30))
        self.max_retries = int(self.opts.get("max_retries", 5))
        self.backoff = float(self.opts.get("backoff_seconds", 0.5))
        self.limiter = RateLimiter(self.opts.get("requests_per_second"))
        self.stats = {"requests": 0, "retries": 0, "records": 0, "pages": 0}
        self._configure_auth()

    # ------------------------------------------------------------------ auth
    def _configure_auth(self) -> None:
        auth = self.opts.get("auth") or {"type": "none"}
        kind = auth.get("type", "none")
        secret = os.getenv(auth["token_env"], auth.get("default")) if auth.get("token_env") else auth.get("token")
        if kind == "bearer":
            if not secret:
                raise ConfigError(f"source {self.source.name}: missing bearer token (env {auth.get('token_env')})")
            self.session.headers["Authorization"] = f"Bearer {secret}"
        elif kind == "api_key":
            self.session.headers[auth.get("header", "X-API-Key")] = secret or ""
        elif kind == "basic":
            self.session.auth = (os.getenv(auth.get("username_env", ""), ""), secret or "")
        elif kind != "none":
            raise ConfigError(f"source {self.source.name}: unsupported auth type {kind}")
        self.session.headers.setdefault("User-Agent", "datapulse-elt/1.0")
        self.session.headers.setdefault("Accept", "application/json")

    # --------------------------------------------------------------- request
    def _get(self, params: dict) -> dict:
        last_error: str | None = None
        for attempt in range(self.max_retries + 1):
            self.limiter.wait()
            self.stats["requests"] += 1
            try:
                resp = self.session.get(self.url, params=params, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                resp = None
            if resp is not None:
                if resp.status_code < 400:
                    return resp.json()
                if resp.status_code not in RETRYABLE_STATUS:
                    raise ExtractionError(f"{self.source.name}: HTTP {resp.status_code} from {self.url}: {resp.text[:300]}")
                last_error = f"HTTP {resp.status_code}"
            if attempt == self.max_retries:
                break
            retry_after = resp.headers.get("Retry-After") if resp is not None else None
            if retry_after is not None and retry_after.replace(".", "", 1).isdigit():
                delay = float(retry_after)
            else:
                delay = self.backoff * (2**attempt) * (0.5 + random.random())
            self.stats["retries"] += 1
            log.debug("%s: %s, retrying in %.2fs (attempt %d)", self.source.name, last_error, delay, attempt + 1)
            time.sleep(delay)
        raise ExtractionError(f"{self.source.name}: giving up after {self.max_retries} retries ({last_error})")

    # ------------------------------------------------------------ pagination
    def pages(self) -> Iterator[list[dict]]:
        pag = self.opts.get("pagination") or {"type": "none"}
        kind = pag.get("type", "none")
        params: dict[str, Any] = dict(self.opts.get("params") or {})
        inc = self.opts.get("incremental")
        if inc and self.watermark:
            params[inc["param"]] = self.watermark
        data_field = pag.get("data_field", self.opts.get("data_field"))
        size = int(pag.get("page_size", 100))
        max_pages = int(pag.get("max_pages", 100_000))

        if kind == "none":
            yield from self._emit(_dig(self._get(params), data_field))
            return

        if kind == "page":
            params[pag.get("size_param", "page_size")] = size
            page = int(pag.get("start_page", 1))
            for _ in range(max_pages):
                params[pag.get("page_param", "page")] = page
                body = self._get(params)
                records = _dig(body, data_field) or []
                yield from self._emit(records)
                has_more = _dig(body, pag["has_more_field"]) if pag.get("has_more_field") else len(records) == size
                if not records or not has_more:
                    return
                page += 1
            return

        if kind == "offset":
            params[pag.get("limit_param", "limit")] = size
            offset = 0
            for _ in range(max_pages):
                params[pag.get("offset_param", "offset")] = offset
                records = _dig(self._get(params), data_field) or []
                yield from self._emit(records)
                if len(records) < size:
                    return
                offset += size
            return

        if kind == "cursor":
            params[pag.get("limit_param", "limit")] = size
            cursor = None
            for _ in range(max_pages):
                if cursor:
                    params[pag.get("cursor_param", "cursor")] = cursor
                body = self._get(params)
                yield from self._emit(_dig(body, data_field) or [])
                cursor = _dig(body, pag.get("next_cursor_field", "next_cursor"))
                if not cursor:
                    return
            return

        raise ConfigError(f"source {self.source.name}: unsupported pagination type {kind}")

    def _emit(self, records: Any) -> Iterator[list[dict]]:
        if records is None:
            records = []
        if not isinstance(records, list):
            raise ExtractionError(f"{self.source.name}: expected a list of records, got {type(records).__name__}")
        self.stats["pages"] += 1
        self.stats["records"] += len(records)
        yield records

    def extract(self) -> list[dict]:
        out: list[dict] = []
        for page in self.pages():
            out.extend(page)
        log.info(
            "%s: extracted %d records in %d requests (%d retries)%s",
            self.source.name,
            self.stats["records"],
            self.stats["requests"],
            self.stats["retries"],
            f" since {self.watermark}" if self.watermark else " (full load)",
        )
        return out
