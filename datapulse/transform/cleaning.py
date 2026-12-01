"""Contract-driven data cleaning and standardisation.

Each source declares a *data contract* in YAML: column types, transforms,
required fields, row-level rules and de-duplication keys. The engine applies
it and splits the input into:

* ``clean``      - typed, standardised, de-duplicated rows ready to load
* ``quarantine`` - rows that broke the contract, kept with the reason
                   (a dead-letter table, so bad data is never silently dropped)
* ``children``   - nested arrays (e.g. order line items) flattened into
                   their own tables
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

import numpy as np
import pandas as pd

NULL_TOKENS = {"", "n/a", "na", "null", "none", "nan", "-", "--", "?", "undefined", "#n/a"}
EMAIL_RE = re.compile(r"^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$")
TRUE_TOKENS = {"true", "t", "yes", "y", "1"}
FALSE_TOKENS = {"false", "f", "no", "n", "0"}

COUNTRY_ALIASES = {
    "US": ["us", "usa", "u.s.", "u.s.a.", "united states", "united states of america", "america"],
    "GB": ["gb", "uk", "u.k.", "united kingdom", "great britain", "england", "scotland", "wales"],
    "DE": ["de", "germany", "deutschland"],
    "FR": ["fr", "france"],
    "IN": ["in", "india", "bharat"],
    "CA": ["ca", "canada"],
    "AU": ["au", "australia"],
    "NL": ["nl", "netherlands", "holland", "the netherlands"],
    "ES": ["es", "spain", "espana"],
    "IT": ["it", "italy", "italia"],
    "SG": ["sg", "singapore"],
    "AE": ["ae", "uae", "united arab emirates"],
    "JP": ["jp", "japan"],
    "BR": ["br", "brazil", "brasil"],
}
COUNTRY_LOOKUP = {alias: iso for iso, aliases in COUNTRY_ALIASES.items() for alias in aliases}


def snake_case(name: str) -> str:
    name = re.sub(r"\(([^)]*)\)", r" \1 ", str(name))  # "Unit Price (USD)" -> "Unit Price USD"
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())  # camelCase -> camel_Case
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
    return name or "column"


@dataclass
class CleanResult:
    clean: pd.DataFrame
    quarantine: pd.DataFrame
    children: dict[str, CleanResult] = field(default_factory=dict)
    stats: dict = field(default_factory=dict)


# ----------------------------------------------------------------- transforms
def _to_text(s: pd.Series) -> pd.Series:
    def conv(v):
        if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NA:
            return None
        if isinstance(v, (dict, list)):
            return json.dumps(v)
        return str(v)

    return s.map(conv).astype("object")


def _apply_transform(s: pd.Series, name: str) -> pd.Series:
    s = s.astype("object")
    notna = s.notna()
    if name == "strip":
        return s.where(~notna, s[notna].astype(str).str.strip())
    if name == "lower":
        return s.where(~notna, s[notna].astype(str).str.lower())
    if name == "upper":
        return s.where(~notna, s[notna].astype(str).str.upper())
    if name == "title":
        return s.where(~notna, s[notna].astype(str).str.title())
    if name == "snake_case":
        return s.where(~notna, s[notna].astype(str).map(snake_case))
    if name == "email":
        cleaned = s[notna].astype(str).str.strip().str.lower()
        return s.where(~notna, cleaned.where(cleaned.str.match(EMAIL_RE), None))
    if name == "phone":
        return s.where(~notna, s[notna].astype(str).str.replace(r"[^0-9+]", "", regex=True))
    if name == "country_code":

        def to_iso(v: str):
            key = v.strip().lower()
            if key in COUNTRY_LOOKUP:
                return COUNTRY_LOOKUP[key]
            return v.strip().upper() if len(v.strip()) == 2 else None

        return s.where(~notna, s[notna].astype(str).map(to_iso))
    if name == "remove_thousands_separator":
        return s.where(~notna, s[notna].astype(str).str.replace(",", "", regex=False))
    raise ValueError(f"unknown transform: {name}")


def _cast(s: pd.Series, dtype: str) -> pd.Series:
    if dtype in ("string", "str", "text"):
        return _to_text(s)
    if dtype in ("float", "double", "decimal", "number"):
        out = pd.to_numeric(_to_text(s).str.replace(",", "", regex=False) if s.dtype == object else s, errors="coerce")
        out = out.astype("Float64")
        return out.round(2) if dtype == "decimal" else out
    if dtype in ("int", "integer", "bigint"):
        num = pd.to_numeric(s, errors="coerce")
        whole = num.notna() & (num % 1 == 0)
        return num.where(whole).astype("Int64")
    if dtype in ("bool", "boolean"):

        def to_bool(v):
            if v is None or (isinstance(v, float) and np.isnan(v)):
                return pd.NA
            if isinstance(v, bool):
                return v
            key = str(v).strip().lower()
            return True if key in TRUE_TOKENS else False if key in FALSE_TOKENS else pd.NA

        return s.map(to_bool).astype("boolean")
    if dtype in ("timestamp", "datetime"):
        return pd.to_datetime(_to_text(s), errors="coerce", utc=True, format="mixed").astype("datetime64[us, UTC]")
    if dtype == "date":
        return (
            pd.to_datetime(_to_text(s), errors="coerce", format="mixed", dayfirst=False).dt.normalize().astype("datetime64[us]")
        )
    raise ValueError(f"unknown type: {dtype}")


def _cast_date_with_format(s: pd.Series, fmt: str) -> pd.Series:
    return pd.to_datetime(_to_text(s), errors="coerce", format=fmt).astype("datetime64[us]")


# ---------------------------------------------------------------------- engine
def clean_records(
    records: list[dict],
    contract: dict,
    source: str,
    run_id: str,
    children_cfg: list[dict] | None = None,
) -> CleanResult:
    """Apply a data contract to raw records."""
    children_cfg = children_cfg or []
    now = datetime.now(timezone.utc)
    stats = {"input_rows": len(records), "quarantined": 0, "duplicates_removed": 0, "nullified_values": {}}

    # 1. pull nested children out before building the frame
    child_records: dict[str, list[dict]] = {c["target"]: [] for c in children_cfg}
    flat = []
    for rec in records:
        rec = dict(rec)
        for child in children_cfg:
            items = rec.pop(child["field"], None) or []
            for idx, item in enumerate(items, start=1):
                row = dict(item) if isinstance(item, dict) else {"value": item}
                row.setdefault("line_number", idx)
                for key in child["parent_keys"]:
                    row[key] = rec.get(key)
                child_records[child["target"]].append(row)
        flat.append(rec)

    raw = pd.DataFrame(flat)
    if raw.empty:
        empty = CleanResult(clean=pd.DataFrame(), quarantine=_empty_quarantine(), stats=stats)
        for child in children_cfg:
            empty.children[child["target"]] = CleanResult(pd.DataFrame(), _empty_quarantine(), stats={})
        return empty
    raw = raw.astype(object)
    originals = raw.copy()

    # 2. standardise column names, then apply explicit renames
    raw.columns = [snake_case(c) for c in raw.columns]
    originals.columns = raw.columns
    raw = raw.rename(columns=contract.get("rename", {}))
    originals = originals.rename(columns=contract.get("rename", {}))

    # 3. trim strings and normalise null tokens across every column
    def normalise(v):
        if isinstance(v, str):
            v = v.strip()
            return None if v.lower() in NULL_TOKENS else v
        return v

    df = raw.map(normalise)

    columns = contract.get("columns", {})
    reasons = pd.Series([[] for _ in range(len(df))], index=df.index, dtype=object)

    def flag(mask: pd.Series, reason: str) -> None:
        for i in mask[mask].index:
            reasons.at[i] = reasons.at[i] + [reason]

    # 4. transforms + type casting per contract column
    for col, spec in columns.items():
        spec = spec or {}
        if col not in df.columns:
            df[col] = None
        series = df[col]
        for t in spec.get("transforms", []):
            before = series.notna()
            series = _apply_transform(series, t)
            lost = before & series.isna()
            if lost.any():
                stats["nullified_values"][f"{col}:{t}"] = int(lost.sum())
        dtype = spec.get("type", "string")
        before = series.notna()
        if spec.get("format") and dtype in ("date", "timestamp"):
            cast = _cast_date_with_format(series, spec["format"])
        else:
            cast = _cast(series, dtype)
        invalid = before & cast.isna()
        if invalid.any():
            stats["nullified_values"][f"{col}:invalid_{dtype}"] = int(invalid.sum())
            if spec.get("required"):
                flag(invalid, f"invalid {dtype} in required column '{col}'")
        if "accepted_values" in spec:
            bad = cast.notna() & ~cast.isin(spec["accepted_values"])
            if bad.any():
                if spec.get("required"):
                    flag(bad, f"unexpected value in '{col}'")
                cast = cast.where(~bad, None) if dtype in ("string", "str", "text") else cast.mask(bad)
        if spec.get("required"):
            flag(~before, f"missing required column '{col}'")
        df[col] = cast

    # unknown columns (schema drift) are kept as text so nothing is lost
    for col in df.columns:
        if col not in columns:
            df[col] = _to_text(df[col])

    # 5. row-level business rules, e.g. "quantity > 0"
    for rule in contract.get("rules", []):
        try:
            ok = df.eval(rule["expr"])
            ok = pd.Series(ok, index=df.index).fillna(False).astype(bool)
        except Exception as exc:  # pragma: no cover - surfaced to user
            raise ValueError(f"{source}: invalid rule {rule['expr']!r}: {exc}") from exc
        flag(~ok, rule.get("reason", f"rule failed: {rule['expr']}"))

    # 6. split quarantine
    bad_mask = reasons.map(bool)
    quarantine = (
        pd.DataFrame(
            {
                "source": source,
                "run_id": run_id,
                "reason": reasons[bad_mask].map(lambda r: "; ".join(r)),
                "record": originals[bad_mask].apply(lambda r: json.dumps(r.to_dict(), default=str), axis=1)
                if bad_mask.any()
                else pd.Series(dtype=object),
                "quarantined_at": now,
            }
        )
        if bad_mask.any()
        else _empty_quarantine()
    )
    stats["quarantined"] = int(bad_mask.sum())
    df = df[~bad_mask]

    # 7. de-duplicate on business keys, keeping the most recent version
    dedupe = contract.get("dedupe")
    if dedupe and not df.empty:
        keys = dedupe["keys"]
        if dedupe.get("order_by"):
            df = df.sort_values(dedupe["order_by"], ascending=False, kind="stable", na_position="last")
        before = len(df)
        df = df.drop_duplicates(subset=keys, keep="first")
        stats["duplicates_removed"] = before - len(df)
        df = df.sort_index()

    # keep contract columns first, drift columns after
    ordered = [c for c in columns if c in df.columns] + [c for c in df.columns if c not in columns]
    df = df[ordered].reset_index(drop=True)
    stats["output_rows"] = len(df)

    result = CleanResult(clean=df, quarantine=quarantine, stats=stats)

    # 8. clean children and drop orphans whose parent was quarantined
    for child in children_cfg:
        sub = clean_records(child_records[child["target"]], child.get("contract", {}), f"{source}.{child['field']}", run_id)
        if not sub.clean.empty and not df.empty:
            parent_keys = df[child["parent_keys"]].drop_duplicates()
            merged = sub.clean.merge(parent_keys, on=child["parent_keys"], how="left", indicator=True)
            orphans = int((merged["_merge"] != "both").sum())
            sub.clean = merged[merged["_merge"] == "both"].drop(columns="_merge").reset_index(drop=True)
            sub.stats["dropped_with_parent"] = orphans
        result.children[child["target"]] = sub
    return result


def _empty_quarantine() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "source": pd.Series(dtype=object),
            "run_id": pd.Series(dtype=object),
            "reason": pd.Series(dtype=object),
            "record": pd.Series(dtype=object),
            "quarantined_at": pd.Series(dtype="datetime64[us, UTC]"),
        }
    )
