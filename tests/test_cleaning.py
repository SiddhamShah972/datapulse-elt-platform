import pandas as pd

from datapulse.transform.cleaning import clean_records, snake_case

CONTRACT = {
    "columns": {
        "customer_id": {"type": "string", "required": True, "transforms": ["strip", "upper"]},
        "email": {"type": "string", "transforms": ["email"]},
        "country": {"type": "string", "transforms": ["country_code"]},
        "amount": {"type": "decimal"},
        "qty": {"type": "int"},
        "active": {"type": "bool"},
        "updated_at": {"type": "timestamp", "required": True},
    },
    "rules": [{"expr": "qty >= 0", "reason": "negative qty"}],
    "dedupe": {"keys": ["customer_id"], "order_by": "updated_at"},
}


def rec(**kw):
    base = {
        "customer_id": "c-1",
        "email": "a@b.com",
        "country": "USA",
        "amount": "10.456",
        "qty": "2",
        "active": "yes",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    base.update(kw)
    return base


def test_snake_case_handles_messy_headers():
    assert snake_case("Unit Price (USD)") == "unit_price_usd"
    assert snake_case("  Category ") == "category"
    assert snake_case("createdAt") == "created_at"


def test_standardisation_and_types():
    res = clean_records([rec(email="  JOHN.DOE@Example.COM ", country="united kingdom")], CONTRACT, "s", "r1")
    row = res.clean.iloc[0]
    assert row["customer_id"] == "C-1"
    assert row["email"] == "john.doe@example.com"
    assert row["country"] == "GB"
    assert row["amount"] == 10.46
    assert row["qty"] == 2 and row["active"] is True or bool(row["active"]) is True
    assert str(res.clean["updated_at"].dtype).startswith("datetime64")


def test_invalid_optional_values_are_nullified_not_quarantined():
    res = clean_records([rec(email="not-an-email", amount="abc")], CONTRACT, "s", "r1")
    assert len(res.clean) == 1 and res.quarantine.empty
    assert pd.isna(res.clean.iloc[0]["email"]) and pd.isna(res.clean.iloc[0]["amount"])
    assert res.stats["nullified_values"]["email:email"] == 1


def test_contract_violations_go_to_quarantine_with_reason():
    records = [rec(), rec(customer_id=None), rec(customer_id="c-3", updated_at="N/A"), rec(customer_id="c-4", qty="-1")]
    res = clean_records(records, CONTRACT, "crm", "r1")
    assert list(res.clean["customer_id"]) == ["C-1"]
    assert len(res.quarantine) == 3
    reasons = " | ".join(res.quarantine["reason"])
    assert "missing required column 'customer_id'" in reasons
    assert "updated_at" in reasons and "negative qty" in reasons
    assert set(res.quarantine["source"]) == {"crm"}


def test_dedupe_keeps_latest_version():
    records = [
        rec(email="old@x.com", updated_at="2026-01-01"),
        rec(email="new@x.com", updated_at="2026-02-01"),
        rec(customer_id=" C-1 ", email="older@x.com", updated_at="2025-12-01"),
    ]
    res = clean_records(records, CONTRACT, "s", "r1")
    assert len(res.clean) == 1 and res.clean.iloc[0]["email"] == "new@x.com"
    assert res.stats["duplicates_removed"] == 2


def test_schema_drift_columns_are_kept_as_text():
    res = clean_records([rec(loyalty_tier="gold")], CONTRACT, "s", "r1")
    assert res.clean.iloc[0]["loyalty_tier"] == "gold"


def test_nested_children_are_flattened_and_follow_parent_quarantine():
    contract = {"columns": {"order_id": {"type": "string", "required": True}}}
    children = [
        {
            "field": "items",
            "target": "raw.items",
            "parent_keys": ["order_id"],
            "contract": {"columns": {"line_number": {"type": "int"}, "sku": {"type": "string"}, "quantity": {"type": "int"}}},
        }
    ]
    records = [
        {"order_id": "o1", "items": [{"sku": "a", "quantity": 1}, {"sku": "b", "quantity": 2}]},
        {"order_id": None, "items": [{"sku": "c", "quantity": 1}]},
    ]
    res = clean_records(records, contract, "orders", "r1", children)
    items = res.children["raw.items"].clean
    assert list(items["sku"]) == ["a", "b"]
    assert list(items["line_number"]) == [1, 2]
    assert res.children["raw.items"].stats["dropped_with_parent"] == 1


def test_empty_input():
    res = clean_records([], CONTRACT, "s", "r1")
    assert res.clean.empty and res.quarantine.empty
