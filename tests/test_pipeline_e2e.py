"""End-to-end: mock API + landing files -> full load -> incremental load -> marts + DQ."""

from datetime import datetime, timezone

from datapulse.config import PipelineConfig
from datapulse.orchestration.pipeline import Pipeline
from datapulse.warehouse.duckdb_warehouse import Warehouse
from mock_api.generator import write_landing_files


def run(cfg_path, as_of):
    pipeline = Pipeline(PipelineConfig.from_file(cfg_path), as_of=as_of.date())
    try:
        return pipeline.run()
    finally:
        pipeline.close()


def test_full_then_incremental_run(project, mock_api, monkeypatch):
    monkeypatch.setenv("SAAS_API_URL", mock_api.url)
    write_landing_files(project / "data" / "landing")
    cfg_path = project / "config" / "pipeline.yml"

    t1 = datetime(2026, 10, 31, 23, 59, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 30, 23, 59, tzinfo=timezone.utc)

    mock_api.set_as_of(t1)
    first = run(cfg_path, t1)
    assert first["status"] == "success", {n: r.error for n, r in first["results"].items()}

    cfg = PipelineConfig.from_file(cfg_path)
    wh = Warehouse(cfg.warehouse_path)
    orders_t1 = wh.scalar("SELECT count(*) FROM raw.orders")
    revenue_t1 = wh.scalar("SELECT sum(net_revenue_usd) FROM marts.mart_daily_revenue")
    wh.close()

    # re-running the same state is idempotent: nothing new is loaded
    second = run(cfg_path, t1)
    assert second["status"] == "success"
    out = second["results"]["extract_load.erp_products"].output
    assert out["extracted"] == 0  # file manifest skipped the already-processed CSV

    mock_api.set_as_of(t2)
    third = run(cfg_path, t2)
    assert third["status"] == "success"
    assert third["results"]["extract_load.oms_orders"].output["updated"] > 0  # pending -> completed

    wh = Warehouse(cfg.warehouse_path)
    try:
        assert wh.scalar("SELECT count(*) FROM raw.orders") > orders_t1
        assert wh.scalar("SELECT sum(net_revenue_usd) FROM marts.mart_daily_revenue") > revenue_t1
        assert wh.scalar("SELECT count(*) FROM raw.orders") == wh.scalar("SELECT count(DISTINCT order_id) FROM raw.orders")
        assert wh.scalar("SELECT count(*) FROM marts.dim_customer WHERE NOT is_current") > 0  # SCD2 history
        assert wh.scalar("SELECT count(*) FROM meta.quarantine") > 0
        assert wh.scalar("SELECT count(*) FROM meta.dq_results WHERE status = 'fail'") == 0
        assert wh.scalar("SELECT count(*) FROM meta.pipeline_runs WHERE status = 'success'") == 3
    finally:
        wh.close()
    assert (project / "data" / "lake" / "gold" / "fct_orders" / "fct_orders.parquet").exists()


def test_dashboard_builds_from_warehouse(project, mock_api, monkeypatch, tmp_path):
    from datapulse.dashboard import build_dashboard

    monkeypatch.setenv("SAAS_API_URL", mock_api.url)
    write_landing_files(project / "data" / "landing")
    cfg_path = project / "config" / "pipeline.yml"
    t = datetime(2026, 11, 30, 23, 59, tzinfo=timezone.utc)
    mock_api.set_as_of(t)
    assert run(cfg_path, t)["status"] == "success"
    html = build_dashboard(PipelineConfig.from_file(cfg_path).warehouse_path, tmp_path / "site").read_text()
    assert "const D = {" in html and "__DATA__" not in html and '"monthly": [' in html
