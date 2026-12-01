"""A mock SaaS REST API (think Shopify / Stripe / HubSpot) used for demos and tests.

It behaves like real vendor APIs do:

* bearer-token authentication
* page-based pagination (customers, orders) and cursor pagination (payments)
* incremental extraction through ``updated_since`` / ``start_date`` filters
* random ``429 Too Many Requests`` responses with ``Retry-After`` headers
* point-in-time state (``as_of``) so successive pipeline runs see new and
  changed records, exactly like a live system

Run it with:  uvicorn mock_api.app:create_app --factory --port 8000
"""

from __future__ import annotations

import base64
import os
import random
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from mock_api.generator import END, generate_dataset

UTC = timezone.utc


def _parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:  # pragma: no cover - validation path
        raise HTTPException(status_code=400, detail=f"invalid timestamp: {value}") from exc
    return ts if ts.tzinfo else ts.replace(tzinfo=UTC)


def _updated_at(row: dict) -> datetime:
    return datetime.fromisoformat(row["updated_at"].replace("Z", "+00:00"))


def create_app(
    as_of: datetime | None = None,
    fail_rate: float | None = None,
    token: str | None = None,
    seed: int = 42,
) -> FastAPI:
    app = FastAPI(title="Mock SaaS API", version="1.0.0")
    app.state.dataset = generate_dataset(seed)
    env_as_of = os.getenv("MOCK_API_AS_OF")
    app.state.as_of = as_of or (_parse_ts(env_as_of) if env_as_of else END)
    app.state.fail_rate = float(os.getenv("MOCK_API_FAIL_RATE", "0.05")) if fail_rate is None else fail_rate
    app.state.token = token or os.getenv("MOCK_API_TOKEN", "demo-token")
    app.state.rng = random.Random(seed)

    def auth(request: Request, authorization: str | None = Header(default=None)) -> None:
        if authorization != f"Bearer {request.app.state.token}":
            raise HTTPException(status_code=401, detail="invalid or missing bearer token")
        if request.app.state.rng.random() < request.app.state.fail_rate:
            raise HTTPException(status_code=429, detail="rate limit exceeded", headers={"Retry-After": "0"})

    def paginate(rows: list[dict], page: int, page_size: int) -> dict:
        start = (page - 1) * page_size
        chunk = rows[start : start + page_size]
        return {
            "data": chunk,
            "page": page,
            "page_size": page_size,
            "total": len(rows),
            "has_more": start + page_size < len(rows),
        }

    def incremental(rows: list[dict], updated_since: str | None) -> list[dict]:
        since = _parse_ts(updated_since)
        if since:
            rows = [r for r in rows if _updated_at(r) >= since]
        return sorted(rows, key=lambda r: (r["updated_at"], str(r.get("customer_id") or r.get("order_id") or "")))

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "as_of": app.state.as_of.isoformat()}

    @app.get("/v1/customers", dependencies=[Depends(auth)])
    def customers(
        page: int = Query(1, ge=1),
        page_size: int = Query(100, ge=1, le=500),
        updated_since: str | None = None,
    ) -> dict:
        rows = incremental(app.state.dataset.customers_as_of(app.state.as_of), updated_since)
        return paginate(rows, page, page_size)

    @app.get("/v1/orders", dependencies=[Depends(auth)])
    def orders(
        page: int = Query(1, ge=1),
        page_size: int = Query(100, ge=1, le=500),
        updated_since: str | None = None,
    ) -> dict:
        rows = incremental(app.state.dataset.orders_as_of(app.state.as_of), updated_since)
        return paginate(rows, page, page_size)

    @app.get("/v1/payments", dependencies=[Depends(auth)])
    def payments(cursor: str | None = None, limit: int = Query(100, ge=1, le=500), updated_since: str | None = None) -> dict:
        rows = app.state.dataset.payments_as_of(app.state.as_of)
        since = _parse_ts(updated_since)
        if since:
            rows = [r for r in rows if r["_visible_from"] >= since]
        rows = sorted(rows, key=lambda r: r["payment_id"])
        offset = int(base64.urlsafe_b64decode(cursor).decode()) if cursor else 0
        chunk = [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows[offset : offset + limit]]
        nxt = offset + limit
        return {
            "data": chunk,
            "next_cursor": base64.urlsafe_b64encode(str(nxt).encode()).decode() if nxt < len(rows) else None,
        }

    @app.get("/v1/fx-rates", dependencies=[Depends(auth)])
    def fx_rates(start_date: str | None = None) -> dict:
        rows = app.state.dataset.fx_as_of(app.state.as_of)
        if start_date:
            rows = [r for r in rows if r["date"] >= start_date[:10]]
        return {"base": "USD", "rates": rows}

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse({"error": exc.detail}, status_code=exc.status_code, headers=exc.headers)

    return app
