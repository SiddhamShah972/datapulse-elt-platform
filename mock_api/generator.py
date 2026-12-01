"""Deterministic generator of realistic, intentionally *messy* business data.

It simulates the systems a typical company runs:

* a SaaS CRM / order-management system exposed over a REST API
  (customers, orders with nested line items, payments, FX rates)
* an ERP that drops a product catalogue as a CSV export
* a marketing team that exports monthly ad spend as a CSV

Real-world data problems are injected on purpose so the pipeline has
something to clean: duplicated records, inconsistent casing and country
names, invalid e-mails, malformed timestamps, negative quantities,
orphaned foreign keys and missing primary keys.
"""

from __future__ import annotations

import csv
import math
import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
START = datetime(2025, 1, 1, tzinfo=UTC)
END = datetime(2026, 11, 30, 23, 59, tzinfo=UTC)

FIRST_NAMES = [
    "Aarav",
    "Olivia",
    "Liam",
    "Emma",
    "Noah",
    "Ava",
    "Lucas",
    "Mia",
    "Ethan",
    "Sofia",
    "Arjun",
    "Isla",
    "Mateo",
    "Chloe",
    "Leon",
    "Hannah",
    "Kenji",
    "Priya",
    "Oscar",
    "Zara",
    "Felix",
    "Amelia",
    "Rohan",
    "Grace",
    "Hugo",
    "Lea",
    "Daniel",
    "Ananya",
    "Max",
    "Nora",
]
LAST_NAMES = [
    "Shah",
    "Smith",
    "Muller",
    "Martin",
    "Patel",
    "Johnson",
    "Brown",
    "Dubois",
    "Schmidt",
    "Garcia",
    "Kumar",
    "Wilson",
    "Taylor",
    "Bernard",
    "Fischer",
    "Lee",
    "Mehta",
    "Clarke",
    "Weber",
    "Moreau",
    "Singh",
    "Walker",
    "Lopez",
    "Wagner",
    "Rao",
]
# (canonical ISO-2, currency, messy spellings that real CRMs accumulate, cities)
COUNTRIES = [
    ("US", "USD", ["US", "USA", "United States", "united states", "U.S."], ["New York", "Austin", "Seattle"]),
    ("GB", "GBP", ["GB", "UK", "United Kingdom", "england"], ["London", "Manchester", "Leeds"]),
    ("DE", "EUR", ["DE", "Germany", "Deutschland"], ["Berlin", "Munich", "Hamburg"]),
    ("FR", "EUR", ["FR", "France", "france"], ["Paris", "Lyon", "Nantes"]),
    ("IN", "INR", ["IN", "India", "india", "Bharat"], ["Mumbai", "Bengaluru", "Ahmedabad"]),
]
COUNTRY_WEIGHTS = [0.38, 0.17, 0.15, 0.1, 0.2]
SEGMENTS = ["SMB", "Mid-Market", "Enterprise"]
CHANNELS = ["organic", "paid_search", "social", "referral", "partner"]
CATEGORIES = {
    "Software Licenses": (49, 1200),
    "Hardware": (80, 2500),
    "Support Plans": (99, 900),
    "Training": (150, 1800),
    "Accessories": (9, 120),
}
FX_START = {"EUR": 1.09, "GBP": 1.27, "INR": 0.012}


def _iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Version:
    """A record as it looked from ``valid_from`` onwards."""

    valid_from: datetime
    payload: dict


@dataclass
class Dataset:
    products: list[dict] = field(default_factory=list)
    customers: list[list[Version]] = field(default_factory=list)
    orders: list[list[Version]] = field(default_factory=list)
    payments: list[dict] = field(default_factory=list)
    fx_rates: list[dict] = field(default_factory=list)
    marketing_spend: list[dict] = field(default_factory=list)

    # -- point-in-time views used by the API ---------------------------------
    @staticmethod
    def _as_of(versions_list: list[list[Version]], as_of: datetime) -> list[dict]:
        out = []
        for versions in versions_list:
            visible = [v for v in versions if v.valid_from <= as_of]
            if visible:
                out.append(visible[-1].payload)
        return out

    def customers_as_of(self, as_of: datetime) -> list[dict]:
        rows = self._as_of(self.customers, as_of)
        # The CRM export has a known bug: a handful of records are emitted twice.
        dupes = [dict(r) for i, r in enumerate(rows) if i % 97 == 0]
        return rows + dupes

    def orders_as_of(self, as_of: datetime) -> list[dict]:
        return self._as_of(self.orders, as_of)

    def payments_as_of(self, as_of: datetime) -> list[dict]:
        return [p for p in self.payments if p["_visible_from"] <= as_of]

    def fx_as_of(self, as_of: datetime) -> list[dict]:
        cutoff = as_of.date().isoformat()
        return [r for r in self.fx_rates if r["date"] <= cutoff]


def generate_dataset(seed: int = 42, n_customers: int = 800) -> Dataset:
    rng = random.Random(seed)
    ds = Dataset()

    # ---------------------------------------------------------------- products
    sku_prices: dict[str, float] = {}
    n = 1
    for category, (lo, hi) in CATEGORIES.items():
        for _ in range(12):
            sku = f"SKU-{n:04d}"
            price = round(math.exp(rng.uniform(math.log(lo), math.log(hi))), 2)
            sku_prices[sku] = price
            ds.products.append(
                {
                    "SKU": sku,
                    "Product Name": f"{category.split()[0]} Item {n:03d}",
                    "Category ": category,
                    "Unit Price (USD)": price,
                    "Unit Cost": round(price * rng.uniform(0.35, 0.7), 2),
                    "Active": rng.choice(["Y", "Y", "Y", "yes", "N"]),
                    "Last Modified": (START + timedelta(days=rng.randint(0, 600))).strftime("%d/%m/%Y"),
                }
            )
            n += 1
    skus = list(sku_prices)

    # -------------------------------------------------------------- fx rates
    rates = dict(FX_START)
    day = START.date()
    while day <= END.date():
        for cur in rates:
            rates[cur] *= math.exp(rng.gauss(0, 0.004))
            ds.fx_rates.append({"date": day.isoformat(), "currency": cur, "rate_to_usd": round(rates[cur], 6)})
        day += timedelta(days=1)
    fx_lookup = {(r["date"], r["currency"]): r["rate_to_usd"] for r in ds.fx_rates}

    def to_local(usd: float, currency: str, d: date) -> float:
        if currency == "USD":
            return usd
        return usd / fx_lookup[(d.isoformat(), currency)]

    # ------------------------------------------------------------- customers
    span_days = (END - START).days
    customer_meta = []
    for i in range(1, n_customers + 1):
        country_idx = rng.choices(range(len(COUNTRIES)), weights=COUNTRY_WEIGHTS)[0]
        iso, currency, spellings, cities = COUNTRIES[country_idx]
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        # sign-ups accelerate over time (a growing business)
        created = START + timedelta(days=int(span_days * rng.random() ** 0.8), minutes=rng.randint(0, 1439))
        cid = f"CUST-{i:05d}"
        email = f"{first}.{last}{i}@example.com".lower()
        roll = rng.random()
        if roll < 0.03:
            email = f"  {email.upper()} "  # messy casing / whitespace
        elif roll < 0.05:
            email = None  # missing
        elif roll < 0.06:
            email = email.replace("@", " at ")  # invalid
        base = {
            "customer_id": cid if rng.random() > 0.004 else None,  # missing PK -> quarantine
            "first_name": first if rng.random() > 0.02 else first.upper(),
            "last_name": last,
            "email": email,
            "phone": f"+{rng.randint(1, 99)} {rng.randint(100, 999)}-{rng.randint(1000000, 9999999)}",
            "country": rng.choice(spellings),
            "city": rng.choice(cities),
            "segment": rng.choices(SEGMENTS, weights=[0.6, 0.3, 0.1])[0],
            "acquisition_channel": rng.choices(CHANNELS, weights=[0.3, 0.25, 0.2, 0.15, 0.1])[0],
            "signup_date": created.date().isoformat(),
            "created_at": _iso(created),
            "updated_at": _iso(created),
        }
        versions = [Version(created, base)]
        # ~18% of customers later change segment or move country (SCD2 material)
        if rng.random() < 0.18:
            changed_at = created + timedelta(days=rng.randint(20, 400), hours=rng.randint(0, 23))
            if changed_at < END:
                v2 = dict(base)
                if rng.random() < 0.7:
                    v2["segment"] = SEGMENTS[min(SEGMENTS.index(base["segment"]) + 1, 2)]
                else:
                    v2["city"] = rng.choice(cities)
                v2["updated_at"] = _iso(changed_at)
                versions.append(Version(changed_at, v2))
        ds.customers.append(versions)
        customer_meta.append((cid, created, currency, base["segment"]))

    # --------------------------------------------------------- orders/payments
    order_no = 1
    payment_no = 1
    statuses = ["completed", "completed", "completed", "completed", "shipped", "cancelled", "refunded"]
    for cid, created, currency, segment in customer_meta:
        intensity = {"SMB": 4, "Mid-Market": 7, "Enterprise": 11}[segment]
        n_orders = max(0, int(rng.gauss(intensity, intensity / 2)))
        for _ in range(n_orders):
            order_ts = created + timedelta(
                days=rng.expovariate(1 / 120) if rng.random() < 0.6 else rng.uniform(0, (END - created).days),
                minutes=rng.randint(0, 1439),
            )
            if order_ts > END:
                continue
            oid = f"ORD-{order_no:06d}"
            order_no += 1
            items = []
            for line in range(1, rng.randint(1, 4) + 1):
                sku = rng.choice(skus)
                qty = rng.choices([1, 2, 3, 5, 10], weights=[0.5, 0.2, 0.15, 0.1, 0.05])[0]
                if rng.random() < 0.004:
                    qty = -qty  # data-entry error -> quarantine
                items.append(
                    {
                        "line_number": line,
                        "sku": sku if rng.random() > 0.01 else f" {sku.lower()} ",
                        "quantity": qty,
                        "unit_price": round(to_local(sku_prices[sku], currency, order_ts.date()), 2),
                    }
                )
            subtotal = sum(max(i["quantity"], 0) * i["unit_price"] for i in items)
            discount = round(subtotal * rng.choice([0, 0, 0, 0.05, 0.1]), 2)
            shipping = round(rng.choice([0, 0, 9.99, 19.99]), 2)
            final_status = rng.choice(statuses)
            ts_str = _iso(order_ts)
            fmt_roll = rng.random()
            if fmt_roll < 0.08:
                ts_str = order_ts.strftime("%Y-%m-%d %H:%M:%S")  # different upstream format
            elif fmt_roll < 0.083:
                ts_str = "N/A"  # unparseable -> quarantine
            customer_ref = cid if rng.random() > 0.003 else "CUST-99999"  # orphan FK
            pending = {
                "order_id": oid,
                "customer_id": customer_ref,
                "order_ts": ts_str,
                "status": "pending",
                "currency": currency if rng.random() > 0.02 else currency.lower(),
                "subtotal": round(subtotal, 2),
                "discount_amount": discount,
                "shipping_amount": shipping,
                "items": items,
                "updated_at": _iso(order_ts),
            }
            settled_at = order_ts + timedelta(hours=rng.randint(2, 96))
            final = dict(pending, status=final_status, updated_at=_iso(settled_at))
            ds.orders.append([Version(order_ts, pending), Version(settled_at, final)])

            if final_status == "cancelled" or customer_ref is None:
                continue
            total = round(subtotal - discount + shipping, 2)
            pay_roll = rng.random()
            method = rng.choice(["card", "card", "bank_transfer", "paypal"])
            # occasional failed attempt before a successful one
            if rng.random() < 0.04:
                attempt = order_ts + timedelta(hours=1)
                ds.payments.append(_payment(payment_no, oid, total, currency, method, "failed", attempt))
                payment_no += 1
            if pay_roll < 0.84:  # paid in full (net-30 terms, some late)
                paid_at = order_ts + timedelta(days=rng.choice([0, 0, 1, 5, 14, 28, 45, 70]), hours=rng.randint(1, 20))
                ds.payments.append(_payment(payment_no, oid, total, currency, method, "succeeded", paid_at))
                payment_no += 1
            elif pay_roll < 0.92:  # partial payment
                paid_at = order_ts + timedelta(days=rng.randint(3, 40))
                ds.payments.append(
                    _payment(payment_no, oid, round(total * rng.uniform(0.3, 0.7), 2), currency, method, "succeeded", paid_at)
                )
                payment_no += 1
            # else: unpaid -> shows up in accounts-receivable ageing

    # ------------------------------------------------------- marketing spend
    month = date(2025, 1, 1)
    base_spend = {"paid_search": 18000, "social": 11000, "partner": 6000, "referral": 2500, "organic": 4000}
    while month <= END.date():
        growth = 1 + (month.year - 2025) * 0.25 + month.month * 0.01
        for channel, spend in base_spend.items():
            s = round(spend * growth * rng.uniform(0.85, 1.15), 2)
            impressions = int(s * rng.uniform(40, 90))
            ds.marketing_spend.append(
                {
                    "Month": month.strftime("%Y-%m"),
                    "Channel": channel.replace("_", " ").title(),
                    "Spend (USD)": f"{s:,.2f}",  # thousands separators, as exported from Excel
                    "Impressions": impressions,
                    "Clicks": int(impressions * rng.uniform(0.01, 0.04)),
                }
            )
        month = date(month.year + (month.month // 12), month.month % 12 + 1, 1)
    return ds


def _payment(no: int, oid: str, amount: float, currency: str, method: str, status: str, ts: datetime) -> dict:
    return {
        "payment_id": f"PAY-{no:07d}",
        "order_id": oid,
        "amount": amount,
        "currency": currency,
        "method": method,
        "status": status,
        "paid_at": _iso(ts),
        "updated_at": _iso(ts),
        "_visible_from": ts,
    }


def write_landing_files(landing_dir: str | Path, seed: int = 42) -> list[Path]:
    """Write the ERP product export and marketing spend export to the landing zone."""
    ds = generate_dataset(seed)
    landing = Path(landing_dir)
    written = []
    for sub, name, rows in [
        ("products", "erp_product_export_2026-11.csv", ds.products),
        ("marketing_spend", "marketing_spend_2025_2026.csv", ds.marketing_spend),
    ]:
        target = landing / sub
        target.mkdir(parents=True, exist_ok=True)
        path = target / name
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            if sub == "products":  # ERP exports often repeat a row on page breaks
                writer.writerow(rows[5])
        written.append(path)
    return written
