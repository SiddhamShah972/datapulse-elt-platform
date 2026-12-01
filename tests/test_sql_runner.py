import pytest

from datapulse.transform.sql_runner import SqlModelRunner


def write(root, path, sql):
    p = root / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(sql)


def test_models_run_in_dependency_order(tmp_path, warehouse):
    warehouse.execute("CREATE TABLE raw.orders AS SELECT * FROM (VALUES (1, 10.0), (2, 5.0)) t(id, amount)")
    write(tmp_path, "staging/stg_orders.sql", "SELECT * FROM {{ source('raw', 'orders') }}")
    write(
        tmp_path, "marts/total.sql", "SELECT sum(amount) AS total, {{ var('as_of_date') }} AS as_of FROM {{ ref('stg_orders') }}"
    )
    runner = SqlModelRunner(tmp_path, warehouse, {"as_of_date": "2026-11-30"})
    results = runner.run()
    assert [r["model"] for r in results] == ["staging.stg_orders", "marts.total"]
    assert results[0]["materialized"] == "view" and results[1]["materialized"] == "table"
    assert warehouse.execute("SELECT total, as_of FROM marts.total") == [(15.0, "2026-11-30")]


def test_unknown_ref_and_cycles_are_rejected(tmp_path, warehouse):
    write(tmp_path, "marts/a.sql", "SELECT * FROM {{ ref('missing') }}")
    with pytest.raises(ValueError, match="unknown model"):
        SqlModelRunner(tmp_path, warehouse)
    write(tmp_path, "marts/a.sql", "SELECT * FROM {{ ref('b') }}")
    write(tmp_path, "marts/b.sql", "SELECT * FROM {{ ref('a') }}")
    with pytest.raises(ValueError, match="circular"):
        SqlModelRunner(tmp_path, warehouse).order()


def test_switching_materialization(tmp_path, warehouse):
    write(tmp_path, "marts/m.sql", "SELECT 1 AS x")
    SqlModelRunner(tmp_path, warehouse).run()
    write(tmp_path, "marts/m.sql", "-- materialized: view\nSELECT 2 AS x")
    SqlModelRunner(tmp_path, warehouse).run()
    assert warehouse.scalar("SELECT x FROM marts.m") == 2


def test_project_models_parse(warehouse):
    from pathlib import Path

    runner = SqlModelRunner(Path(__file__).parent.parent / "sql", warehouse, {"as_of_date": "2026-11-30"})
    names = [m.name for m in runner.order()]
    assert names.index("fct_orders") > names.index("dim_customer")
    assert "mart_ar_aging" in names
