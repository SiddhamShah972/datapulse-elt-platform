# DataPulse: Config-Driven ELT Data Platform

[![CI](https://github.com/SiddhamShah972/datapulse-elt-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/SiddhamShah972/datapulse-elt-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![DuckDB](https://img.shields.io/badge/warehouse-DuckDB-yellow)
![License](https://img.shields.io/badge/license-MIT-green)
[![Live demo](https://img.shields.io/badge/live%20demo-dashboard-2370cd)](https://siddhamshah972.github.io/datapulse-elt-platform/)

### 🔗 [Live demo dashboard →](https://siddhamshah972.github.io/datapulse-elt-platform/)

Every push (and a daily schedule) reruns the whole pipeline on GitHub Actions and republishes
this dashboard: revenue, receivables ageing, cohort retention, RFM segments, marketing CAC/ROAS,
plus the pipeline's own task log, watermarks, quarantine and data-quality results.

**DataPulse is a production-style data platform that pulls a company's scattered operational data
(SaaS APIs, ERP exports, spreadsheets) into one trusted warehouse and turns it into the reports
finance, sales and marketing ask for every day: revenue, receivables, customer lifetime value,
retention and marketing ROI.**

Most companies have the same problem: customers live in a CRM, orders in an order system,
payments in a billing tool, products in an ERP and ad spend in a spreadsheet. Nobody can answer
*"how much revenue did we make last month in USD, who owes us money, and which marketing channel
actually pays back?"* without a day of copy-pasting. DataPulse automates that end to end,
incrementally, with data-quality gates, full history and an audit trail.

You add a new data source by writing YAML. No code changes are needed.

---

## What it does

```mermaid
flowchart LR
    subgraph Sources
        A1[CRM API<br/>customers]
        A2[Order API<br/>orders + line items]
        A3[Billing API<br/>payments]
        A4[FX rates API]
        F1[ERP CSV export<br/>products]
        F2[Excel/CSV<br/>marketing spend]
    end

    subgraph Ingestion
        X[REST extractor<br/>auth · pagination · retries<br/>rate limit · watermarks]
        Y[File extractor<br/>CSV/JSON/Parquet/Excel<br/>SHA-256 manifest]
    end

    subgraph Lake["Data lake (local / S3 / GCS / MinIO)"]
        B[(Bronze<br/>raw JSONL.gz)]
        S[(Silver<br/>clean Parquet)]
        G[(Gold<br/>mart Parquet)]
    end

    subgraph Warehouse["DuckDB warehouse"]
        R[raw.*<br/>idempotent upserts]
        SN[snapshots.*<br/>SCD Type 2]
        ST[staging.*<br/>views]
        M[marts.*<br/>facts · dims · KPIs]
        Q[meta.*<br/>runs · watermarks ·<br/>quarantine · DQ results]
    end

    A1 & A2 & A3 & A4 --> X
    F1 & F2 --> Y
    X & Y --> B
    B --> C{Contract-driven<br/>cleaning}
    C -->|valid| S --> R
    C -->|invalid| Q
    R --> SN --> ST --> M
    M --> DQ{Data quality<br/>gate}
    DQ -->|pass| G
    DQ -->|fail| AL[Slack alert +<br/>failed run]
```

| Stage | What happens |
|---|---|
| **Extract** | Sources are pulled **in parallel**. The REST extractor handles bearer/API-key/basic auth, `page`/`offset`/`cursor` pagination, exponential backoff with jitter that honours `Retry-After`, client-side rate limiting and **incremental loads** using stored high-water marks. Files are fingerprinted so re-delivered files are skipped. |
| **Bronze** | Every payload is stored raw (gzip JSONL, partitioned by `ingest_date`) for replay and audit. |
| **Clean** | A YAML **data contract** per source standardises column names, trims whitespace, maps null tokens (`N/A`, `-`, `null`…), normalises e-mails, phone numbers and country names (`"usa"`, `"United States"`, `"U.S."` → `US`), casts types, applies business rules (`quantity > 0`), flattens nested JSON arrays into child tables and de-duplicates on business keys (keeping the latest version). |
| **Quarantine** | Rows that break the contract are **never silently dropped**. They go to `meta.quarantine` with the reason and the original record. |
| **Silver / Load** | Clean data is written as Parquet and **upserted** (MERGE by primary key) into the warehouse. Loads are idempotent, and **schema drift** (new upstream columns) is handled automatically with `ALTER TABLE ADD COLUMN`. |
| **Snapshot** | Customer attributes are tracked as a **slowly changing dimension (Type 2)** with `valid_from` / `valid_to` / `is_current`, so you can see a customer's segment *at the time of each order*. |
| **Transform** | A dbt-style SQL runner builds staging views and mart tables in dependency order (`{{ ref() }}`, `{{ source() }}`, `{{ var() }}`). |
| **Quality gate** | 28 declarative checks (`not_null`, `unique`, `accepted_values`, `relationships`, `range`, `row_count`, `freshness`, `expression`, `custom_sql`, including a revenue reconciliation) run after every build. `error` checks fail the run; `warn` checks are logged and stored for trend analysis. |
| **Publish** | Business-ready marts are exported to the lake's **gold** layer as Parquet for BI tools (Power BI, Tableau, Metabase, Superset), notebooks and other teams. |
| **Observe** | Every run, task, row count, retry, watermark, quarantined row and DQ result is recorded in `meta.*`. Failures trigger an optional Slack alert. |

## Business outputs (the marts)

| Mart | Question it answers | Typical user |
|---|---|---|
| `mart_daily_revenue` | Orders, net revenue, refunds, discounts, margin, AOV and new customers per day and country, all in USD | Finance, leadership |
| `mart_ar_aging` | Who owes us money and how overdue it is (Not yet due / 1-30 / 31-60 / 61-90 / 90+ days) | Finance, collections |
| `mart_customer_ltv` | Lifetime value, margin and **RFM segmentation** (Champions, Loyal, At Risk, Hibernating…) | CRM, retention, sales |
| `mart_cohort_retention` | Monthly cohort retention curves | Product, growth |
| `mart_marketing_roi` | Spend vs customers acquired, **CAC** and 90-day revenue (ROAS) by channel | Marketing |
| `fct_orders`, `fct_order_lines` | Order and product-level facts with FX conversion, payment status and point-in-time customer segment | Analysts |
| `dim_customer` (SCD2), `dim_product`, `dim_date` | Conformed dimensions | Everyone |

## Quick start

```bash
git clone https://github.com/SiddhamShah972/datapulse-elt-platform.git
cd datapulse-elt-platform
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

datapulse demo        # mock API + full load + incremental load + KPI report (~5 seconds)
```

`datapulse demo` starts the bundled mock SaaS API, which deliberately sends dirty data and random
`429` rate-limit errors. It then runs the pipeline twice:

1. **Initial full load** of the source systems as they looked on 2026-10-31.
2. **Incremental load** one month later. Only new and changed records are pulled; pending orders
   become completed, customers change segment (new SCD2 versions), and new payments arrive.

<details>
<summary>Sample output</summary>

```
extract_load.fx_rates            SUCCESS  0.22s  extracted=93  new=90  updated=3  quarantined=0
extract_load.crm_customers       SUCCESS  0.29s  extracted=59  new=49  updated=8  quarantined=0
extract_load.billing_payments    SUCCESS  0.29s  extracted=325 new=324 updated=1  quarantined=0
extract_load.oms_orders          SUCCESS  0.35s  extracted=524 new=496 updated=25 quarantined=6
extract_load.erp_products        SUCCESS  0.05s  extracted=0   (file already processed)
snapshot                         SUCCESS  customers_snapshot: 54 new versions, 5 changed
transform                        SUCCESS  17 models
quality                          SUCCESS  28 passed, 0 warnings, 0 failed
publish                          SUCCESS  7 marts -> data/lake/gold

Accounts receivable ageing (USD)
 ageing_bucket  open_invoices  outstanding_usd
0. Not yet due            176         384198.0
  1. 1-30 days             88         191785.0
 2. 31-60 days             28          58799.0
 3. 61-90 days             31          45374.0
   4. 90+ days            250         413997.0

Marketing efficiency (2026-11)
    channel  spend_usd  new_customers  cac_usd  roas_90d
paid_search    25181.0              8   3148.0      0.95
     social    13894.0              9   1544.0      1.81
    organic     6000.0             17    353.0      9.46
```
</details>

### Other commands

```bash
datapulse run                                   # run all stages against configured sources
datapulse run --stages extract --sources oms_orders
datapulse run --stages transform,quality        # rebuild models + re-test only
datapulse run --full-refresh                    # ignore watermarks / file manifest
datapulse run --as-of 2026-11-30                # business date for ageing & freshness
datapulse status                                # run history, watermarks, quarantine, DQ
datapulse report                                # headline KPIs
datapulse lineage [--json]                      # model dependency graph
datapulse dashboard --out site                  # static HTML dashboard (what the live demo serves)
datapulse mock-api --port 8000                  # serve the mock API on its own
```

Or use `make demo`, `make test`, `make lint`, `make docker-up`.

### Run on a local "cloud" with Docker

```bash
docker compose up --build
```

This starts **MinIO** (S3-compatible object storage, console at http://localhost:9001), the mock
API and a pipeline run that writes bronze/silver/gold to `s3://datapulse-lake`. Pointing the
same code at AWS S3, GCS or Azure takes three environment variables:

```bash
DP_LAKE_ROOT=s3://my-company-lake/datapulse AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... datapulse run
```

## Plug in your company's sources

Every source is a YAML block in [`config/pipeline.yml`](config/pipeline.yml). For example, to add
a vendor API:

```yaml
sources:
  - name: helpdesk_tickets
    type: rest_api
    base_url: https://api.your-helpdesk.com
    endpoint: /v2/tickets
    auth: {type: bearer, token_env: HELPDESK_TOKEN}
    pagination: {type: cursor, data_field: results, next_cursor_field: meta.next, page_size: 100}
    incremental: {param: updated_after, cursor_field: updated_at}
    requests_per_second: 5
    target: raw.tickets
    primary_key: [ticket_id]
    contract:
      columns:
        ticket_id:  {type: string, required: true}
        priority:   {type: string, transforms: [lower], accepted_values: [low, normal, high, urgent]}
        requester:  {type: string, transforms: [email]}
        created_at: {type: timestamp, required: true}
        updated_at: {type: timestamp, required: true}
      dedupe: {keys: [ticket_id], order_by: updated_at}
```

Then add a model in `sql/marts/` that uses `{{ source('raw', 'tickets') }}` and add checks to
`config/quality.yml`. See [docs/onboarding-a-new-source.md](docs/onboarding-a-new-source.md) for
every option.

## Orchestration and scheduling

| Option | How |
|---|---|
| **Built-in** | `datapulse run`: a dependency-aware DAG executor with parallel extraction, per-task retries and skip-downstream-on-failure. Works from cron, a container or a CI job. |
| **Apache Airflow** | [`orchestration/airflow/datapulse_dag.py`](orchestration/airflow/datapulse_dag.py): one Airflow task per source and stage, daily schedule, retries, `{{ ds }}` as the business date. |
| **GitHub Pages** | [`.github/workflows/pages.yml`](.github/workflows/pages.yml) runs the pipeline on every push and daily, then publishes the [live dashboard](https://siddhamshah972.github.io/datapulse-elt-platform/). |
| **GitHub Actions** | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs lint, tests on Python 3.10-3.12, the full end-to-end demo (uploading the gold marts as an artifact) and a Docker build. |

## Project structure

```
datapulse-elt-platform/
├── config/
│   ├── pipeline.yml          # sources, contracts, lake/warehouse, snapshots, publish
│   └── quality.yml           # data-quality checks
├── datapulse/
│   ├── ingestion/            # REST API extractor, landing-zone file extractor
│   ├── storage/lake.py       # bronze/silver/gold on local disk or object storage (fsspec)
│   ├── transform/
│   │   ├── cleaning.py       # contract-driven cleaning, quarantine, flattening, dedupe
│   │   └── sql_runner.py     # dbt-style model runner (ref/source/var, topo-sorted)
│   ├── warehouse/            # DuckDB: upserts, schema evolution, SCD2, metadata
│   ├── quality/checks.py     # declarative DQ engine
│   ├── orchestration/        # DAG executor + pipeline wiring
│   ├── dashboard.py          # static HTML dashboard generator (live demo)
│   └── cli.py                # `datapulse` command
├── sql/
│   ├── staging/              # 7 staging views
│   └── marts/                # 10 fact / dimension / KPI tables
├── mock_api/                 # realistic messy SaaS API + data generator (FastAPI)
├── data/landing/             # sample ERP + marketing CSV drops
├── orchestration/airflow/    # Airflow DAG
├── tests/                    # 35 unit + end-to-end tests
├── Dockerfile, docker-compose.yml, Makefile, pyproject.toml
└── .github/workflows/ci.yml
```

## Engineering decisions

- **ELT with a medallion lake.** Raw data is kept forever in bronze, so any bug in cleaning or
  modelling can be fixed and replayed without hitting source APIs again.
- **Idempotency everywhere.** Upserts by primary key, overlapping (`>=`) watermarks plus de-duplication,
  and a file manifest mean re-running a day is always safe.
- **Contracts at the edge.** Typing and validation happen once, before the warehouse, and bad rows
  are quarantined with a reason instead of crashing the run or silently disappearing.
- **DuckDB as the warehouse.** Zero-ops, columnar and fast, and it reads and writes Parquet on S3
  natively. The SQL is ANSI-style and ports to Snowflake, BigQuery or Redshift with minimal dialect changes.
- **No orphaned facts.** Orders referencing a customer the CRM hasn't delivered (or whose record
  was quarantined) get an *inferred member* placeholder in `dim_customer`, so revenue is never
  dropped from customer-level reports. A DQ budget alerts if the number of inferred customers grows.
- **Quality as a gate, not a report.** Marts are only published after the checks pass, and
  `meta.dq_results` keeps the history for SLAs and trend dashboards.
- **Few dependencies.** pandas, DuckDB, PyArrow, requests, fsspec. Nothing needs a cluster.

## Tech stack

**Python** (pandas, PyArrow, requests, FastAPI) · **SQL** (DuckDB) · **Parquet** · **fsspec / S3 / MinIO** ·
**Docker Compose** · **Apache Airflow** · **GitHub Actions** · **pytest** · **ruff**

## Testing

```bash
pytest                    # 35 tests: cleaning, API client, warehouse, SCD2, DQ, DAG, SQL runner, end-to-end
pytest --cov=datapulse
```

The end-to-end test runs a full load, an idempotent re-run and an incremental load against the
mock API, then asserts on row counts, SCD2 history, quarantine, DQ results and gold Parquet output.

## License

MIT
