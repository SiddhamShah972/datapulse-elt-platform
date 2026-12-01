import pytest

from datapulse.config import SourceConfig
from datapulse.ingestion.api_client import ExtractionError, RestApiExtractor


def source(url, endpoint, **opts):
    base = {"base_url": url, "endpoint": endpoint, "auth": {"type": "bearer", "token": "demo-token"}, "backoff_seconds": 0.01}
    base.update(opts)
    return SourceConfig(name="test", type="rest_api", target="raw.t", primary_key=["id"], options=base)


PAGE = {"type": "page", "page_size": 100, "data_field": "data", "has_more_field": "has_more"}
CURSOR = {"type": "cursor", "page_size": 250, "data_field": "data", "next_cursor_field": "next_cursor"}


def test_page_pagination_reads_every_record(mock_api):
    ex = RestApiExtractor(source(mock_api.url, "/v1/customers", pagination=PAGE))
    records = ex.extract()
    total = len(mock_api.app.state.dataset.customers_as_of(mock_api.app.state.as_of))
    assert len(records) == total
    assert ex.stats["pages"] == -(-total // 100)


def test_cursor_pagination(mock_api):
    ex = RestApiExtractor(source(mock_api.url, "/v1/payments", pagination=CURSOR))
    records = ex.extract()
    assert len(records) == len({r["payment_id"] for r in records}) > 1000


def test_incremental_watermark_limits_results(mock_api):
    full = RestApiExtractor(source(mock_api.url, "/v1/orders", pagination=PAGE)).extract()
    inc = RestApiExtractor(
        source(mock_api.url, "/v1/orders", pagination=PAGE, incremental={"param": "updated_since", "cursor_field": "updated_at"}),
        watermark="2026-11-01T00:00:00Z",
    ).extract()
    assert 0 < len(inc) < len(full)
    assert all(r["updated_at"] >= "2026-11-01" for r in inc)


def test_retries_on_rate_limiting(mock_api):
    mock_api.app.state.fail_rate = 0.4
    try:
        ex = RestApiExtractor(source(mock_api.url, "/v1/customers", pagination=PAGE, max_retries=20))
        records = ex.extract()
    finally:
        mock_api.app.state.fail_rate = 0.0
    assert ex.stats["retries"] > 0
    assert len(records) == len(mock_api.app.state.dataset.customers_as_of(mock_api.app.state.as_of))


def test_auth_failure_is_not_retried(mock_api):
    src = source(mock_api.url, "/v1/customers", pagination=PAGE)
    src.options["auth"] = {"type": "bearer", "token": "wrong"}
    ex = RestApiExtractor(src)
    with pytest.raises(ExtractionError, match="401"):
        ex.extract()
    assert ex.stats["requests"] == 1
