import shutil
from pathlib import Path

import pytest

from datapulse.cli import MockApiServer
from datapulse.warehouse.duckdb_warehouse import Warehouse

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def warehouse():
    wh = Warehouse(":memory:")
    yield wh
    wh.close()


@pytest.fixture(scope="session")
def mock_api():
    with MockApiServer(fail_rate=0.0) as api:
        yield api


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A throw-away copy of the project config + SQL models with isolated lake/warehouse paths."""
    shutil.copytree(ROOT / "config", tmp_path / "config")
    shutil.copytree(ROOT / "sql", tmp_path / "sql")
    monkeypatch.delenv("DP_LAKE_ROOT", raising=False)
    monkeypatch.delenv("DP_WAREHOUSE_PATH", raising=False)
    return tmp_path
