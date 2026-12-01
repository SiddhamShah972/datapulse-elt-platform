import pandas as pd


def test_upsert_is_idempotent_and_updates(warehouse):
    df = pd.DataFrame({"id": [1, 2], "name": ["a", "b"]})
    assert warehouse.upsert(df, "raw.t", ["id"], "r1") == {"inserted": 2, "updated": 0}
    assert warehouse.upsert(df, "raw.t", ["id"], "r2") == {"inserted": 0, "updated": 2}
    warehouse.upsert(pd.DataFrame({"id": [2, 3], "name": ["B", "c"]}), "raw.t", ["id"], "r3")
    rows = warehouse.execute("SELECT id, name FROM raw.t ORDER BY id")
    assert rows == [(1, "a"), (2, "B"), (3, "c")]


def test_upsert_schema_evolution_adds_columns(warehouse):
    warehouse.upsert(pd.DataFrame({"id": [1], "name": ["a"]}), "raw.t", ["id"], "r1")
    warehouse.upsert(pd.DataFrame({"id": [2], "name": ["b"], "tier": ["gold"]}), "raw.t", ["id"], "r2")
    assert "tier" in warehouse.columns("raw.t")
    assert warehouse.execute("SELECT tier FROM raw.t ORDER BY id") == [(None,), ("gold",)]


def test_scd2_snapshot_tracks_history(warehouse):
    def load(rows, run):
        df = pd.DataFrame(rows, columns=["cid", "segment", "updated_at"])
        df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True)
        warehouse.upsert(df, "raw.customers", ["cid"], run)
        return warehouse.snapshot_scd2("cust_snap", "raw.customers", "cid", ["segment"], updated_at="updated_at")

    assert load([("c1", "SMB", "2026-01-01"), ("c2", "SMB", "2026-01-01")], "r1") == {"new_versions": 2, "changed_records": 0}
    assert load([("c1", "Enterprise", "2026-03-01")], "r2") == {"new_versions": 1, "changed_records": 1}
    assert load([("c1", "Enterprise", "2026-03-01")], "r3") == {"new_versions": 0, "changed_records": 0}
    hist = warehouse.query_df(
        "SELECT segment, is_current, valid_to FROM snapshots.cust_snap WHERE cid = 'c1' ORDER BY valid_from"
    )
    assert list(hist["segment"]) == ["SMB", "Enterprise"]
    assert list(hist["is_current"]) == [False, True]
    assert pd.notna(hist["valid_to"].iloc[0]) and pd.isna(hist["valid_to"].iloc[1])


def test_watermarks_roundtrip(warehouse):
    assert warehouse.get_watermark("src") is None
    warehouse.set_watermark("src", "updated_at", "2026-01-01T00:00:00Z")
    warehouse.set_watermark("src", "updated_at", "2026-02-01T00:00:00Z")
    assert warehouse.get_watermark("src") == "2026-02-01T00:00:00Z"
