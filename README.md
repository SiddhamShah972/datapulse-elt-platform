<div align="center">

# ⚡ DataPulse

### A config-driven ELT data platform that turns scattered company data into trusted business reports

[![CI](https://github.com/SiddhamShah972/datapulse-elt-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/SiddhamShah972/datapulse-elt-platform/actions/workflows/ci.yml)
[![Live demo](https://img.shields.io/badge/live%20demo-online-2370cd)](https://siddhamshah972.github.io/datapulse-elt-platform/)
![Python](https://img.shields.io/badge/python-3.10%20|%203.11%20|%203.12-blue)
![DuckDB](https://img.shields.io/badge/warehouse-DuckDB-yellow)
![Tests](https://img.shields.io/badge/tests-35%20passing-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

**[🔗 Live dashboard](https://siddhamshah972.github.io/datapulse-elt-platform/)** ·
**[Quick start](#-quick-start)** ·
**[Architecture](#-architecture)** ·
**[Add a data source](#-plug-in-your-own-data-sources)**

<a href="https://siddhamshah972.github.io/datapulse-elt-platform/"><img src="docs/images/dashboard.png" alt="DataPulse live dashboard" width="860"></a>

</div>

---

## 💡 The problem

In almost every company, the data needed to run the business lives in different places:

| System | Data | Format |
|---|---|---|
| CRM | Customers | REST API |
| Order system | Orders + line items | REST API (nested JSON) |
| Billing | Payments | REST API (cursor pagination) |
| FX provider | Daily exchange rates | REST API |
| ERP | Product catalogue | CSV export |
| Marketing team | Ad spend per channel | Excel / CSV |

Answering *"How much did we make last month in USD? Who owes us money? Which marketing channel pays back?"*
usually means hours of copy-paste. **DataPulse automates the whole flow**: incrementally, with data-quality
gates, full history and an audit trail. Onboarding a new source is a YAML change, not a code change.

## 📊 What it delivers

| Report | Answers | Used by |
|---|---|---|
| 💰 **Daily revenue** | Orders, net revenue, refunds, margin, AOV, new customers, by country, in USD | Finance, leadership |
| 🧾 **AR ageing** | Who owes money and how overdue (not due / 1-30 / 31-60 / 61-90 / 90+ days) | Finance, collections |
| 👥 **Customer LTV + RFM** | Lifetime value and segments: Champions, Loyal, At Risk, Hibernating… | CRM, sales |
| 🔁 **Cohort retention** | Share of each monthly cohort that keeps buying | Product, growth |
| 📣 **Marketing ROI** | Spend, new customers, CAC and 90-day ROAS per channel | Marketing |

These are built from conformed `fct_orders`, `fct_order_lines`, `dim_customer` (SCD2), `dim_product` and `dim_date` tables.

## 🏗 Architecture

```mermaid
flowchart LR
    subgraph S[Sources]
        A[SaaS REST APIs]
        F[CSV / Excel drops]
    end
    subgraph L["Data lake · local / S3 / MinIO"]
        B[(Bronze<br/>raw JSONL)]
        SV[(Silver<br/>clean Parquet)]
        G[(Gold<br/>mart Parquet)]
    end
    subgraph W[DuckDB warehouse]
        R[raw · upserts]
        SN[snapshots · SCD2]
        M[staging → marts]
        Q[meta · runs, watermarks,<br/>quarantine, DQ]
    end
    A & F --> B --> C{Data contract<br/>cleaning}
    C -->|valid| SV --> R --> SN --> M --> DQ{Quality gate}
    C -->|invalid| Q
    DQ -->|pass| G --> D[Live dashboard]
    DQ -->|fail| X[Failed run + Slack alert]
```

## ✨ Key features

<table>
<tr><td width="50%" valign="top">

**🔌 Ingestion**
- Generic REST extractor: bearer / API-key / basic auth
- `page`, `offset` and `cursor` pagination
- Retries with exponential backoff, honours `Retry-After`
- Client-side rate limiting
- **Incremental loads** via stored watermarks
- CSV / Excel / JSON / Parquet files with SHA-256 de-duplication
- Parallel extraction

</td><td width="50%" valign="top">

**🧹 Cleaning & quality**
- YAML **data contracts**: types, transforms, rules
- Normalises e-mails, phones, countries (`"usa"` → `US`), dates
- Flattens nested JSON into child tables
- De-duplication that keeps the latest version
- **Quarantine** table: bad rows are kept with a reason, never dropped
- 28 declarative **DQ checks** that gate publishing

</td></tr>
<tr><td valign="top">

**🏛 Warehouse & modelling**
- Idempotent MERGE upserts with **schema evolution**
- **SCD Type 2** history (point-in-time segment per order)
- Inferred members, so no fact is ever orphaned
- dbt-style SQL runner: `ref()`, `source()`, `var()`
- Dependency-ordered model DAG + `lineage` command

</td><td valign="top">

**🚀 Ops & delivery**
- DAG executor with retries and skip-on-failure
- Full audit trail in `meta.*` + Slack alerts
- Apache Airflow DAG included
- Docker Compose with MinIO (S3)
- GitHub Actions CI + **auto-published live dashboard**

</td></tr>
</table>

## 🚀 Quick start

```bash
git clone https://github.com/SiddhamShah972/datapulse-elt-platform.git
cd datapulse-elt-platform
pip install -e ".[dev]"

datapulse demo          # full load + incremental load + KPI report (~5 s)
```

The demo starts a bundled **mock SaaS API** that sends deliberately messy data and random `429` rate-limit
errors. It then runs the pipeline twice: a **full load** (as of 2026-10-31), then an **incremental load** one month
later that picks up only new and changed records.

```text
extract_load.oms_orders          SUCCESS  extracted=524 new=496 updated=25 quarantined=6
extract_load.crm_customers       SUCCESS  extracted=59  new=49  updated=8  quarantined=0
extract_load.erp_products        SUCCESS  extracted=0   (file already processed)
snapshot                         SUCCESS  54 new versions, 5 changed (SCD2)
transform                        SUCCESS  17 models
quality                          SUCCESS  28 passed, 0 warnings, 0 failed
publish                          SUCCESS  7 marts → data/lake/gold
```

<details>
<summary><b>All commands</b></summary>

```bash
datapulse run                                # all stages
datapulse run --stages extract --sources oms_orders
datapulse run --stages transform,quality     # rebuild + re-test only
datapulse run --full-refresh                 # ignore watermarks / file manifest
datapulse run --as-of 2026-11-30             # business date for ageing & freshness
datapulse status                             # runs, watermarks, quarantine, DQ
datapulse report                             # headline KPIs in the terminal
datapulse lineage [--json]                   # model dependency graph
datapulse dashboard --out site               # build the static dashboard
datapulse mock-api --port 8000               # run the mock API alone
```

There are also `make` shortcuts: `make demo`, `make test`, `make lint`, `make docker-up`.
</details>

### ☁️ Run on a local cloud stack

```bash
docker compose up --build     # MinIO (S3) + mock API + pipeline → s3://datapulse-lake
```

Pointing at real AWS S3, GCS or Azure takes only environment variables:

```bash
DP_LAKE_ROOT=s3://my-company-lake/datapulse AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... datapulse run
```

## 🔧 Plug in your own data sources

Add a block to [`config/pipeline.yml`](config/pipeline.yml):

```yaml
- name: helpdesk_tickets
  type: rest_api
  base_url: https://api.your-helpdesk.com
  endpoint: /v2/tickets
  auth: {type: bearer, token_env: HELPDESK_TOKEN}
  pagination: {type: cursor, data_field: results, next_cursor_field: meta.next}
  incremental: {param: updated_after, cursor_field: updated_at}
  target: raw.tickets
  primary_key: [ticket_id]
  contract:
    columns:
      ticket_id:  {type: string, required: true}
      priority:   {type: string, transforms: [lower], accepted_values: [low, normal, high, urgent]}
      updated_at: {type: timestamp, required: true}
    dedupe: {keys: [ticket_id], order_by: updated_at}
```

Then add a SQL model using `{{ source('raw', 'tickets') }}` and checks in [`config/quality.yml`](config/quality.yml).
Every option is documented in **[docs/onboarding-a-new-source.md](docs/onboarding-a-new-source.md)**.

## 🗂 Project structure

```
├── config/            pipeline.yml (sources, contracts, storage) · quality.yml (DQ checks)
├── datapulse/
│   ├── ingestion/     REST API + landing-zone file extractors
│   ├── storage/       bronze / silver / gold lake (fsspec: local, S3, GCS)
│   ├── transform/     contract-driven cleaning · dbt-style SQL runner
│   ├── warehouse/     DuckDB upserts, schema evolution, SCD2, metadata
│   ├── quality/       declarative data-quality engine
│   ├── orchestration/ DAG executor + pipeline
│   ├── dashboard.py   static dashboard generator
│   └── cli.py         `datapulse` command
├── sql/               7 staging views · 10 mart tables
├── mock_api/          realistic messy SaaS API (FastAPI)
├── orchestration/     Airflow DAG
├── tests/             35 unit + end-to-end tests
└── .github/workflows/ CI · live-demo deployment
```

## 🧠 Engineering decisions

| Decision | Why |
|---|---|
| **ELT + medallion lake** | Raw data is kept in bronze, so fixes can be replayed without calling source APIs again |
| **Idempotent everything** | Key-based upserts, overlapping watermarks + dedupe, file manifest: re-running a day is always safe |
| **Contracts at the edge** | Validate once before the warehouse and quarantine bad rows instead of crashing or silently dropping them |
| **Inferred members** | Orders whose customer is missing still count in customer reports; a DQ budget alerts if this grows |
| **DuckDB** | Zero-ops columnar engine that reads S3 Parquet natively; ANSI-style SQL ports to Snowflake / BigQuery |
| **Quality as a gate** | Marts are published only after checks pass; results are stored for trend analysis |

## 🛠 Tech stack

`Python` · `pandas` · `PyArrow` · `SQL` · `DuckDB` · `Parquet` · `FastAPI` · `fsspec / S3 / MinIO` ·
`Docker` · `Apache Airflow` · `GitHub Actions` · `pytest` · `ruff`

## ✅ Testing

```bash
pytest --cov=datapulse     # 35 tests: cleaning, API client, warehouse, SCD2, DQ, DAG, SQL runner, end-to-end
```

CI runs lint, tests on Python 3.10-3.12, the full end-to-end demo and a Docker build on every push.

---

<div align="center">

**Built by [Siddham Shah](https://github.com/SiddhamShah972)** · MIT License · ⭐ Star the repo if you find it useful

</div>
