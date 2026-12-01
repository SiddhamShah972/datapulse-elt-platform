# Onboarding a new data source

Adding a source takes three steps:

1. Describe the source in `config/pipeline.yml`.
2. Model it in `sql/`.
3. Protect it with checks in `config/quality.yml`.

## 1. Source definition

### Common keys

| Key | Required | Description |
|---|---|---|
| `name` | yes | Unique source name (used for watermarks, the lake path and logs) |
| `type` | yes | `rest_api` or `file` |
| `target` | yes | Warehouse table, e.g. `raw.tickets` |
| `primary_key` | yes | List of columns used for idempotent upserts |
| `contract` | no | Cleaning and validation rules (see below) |
| `children` | no | Nested arrays to flatten into child tables |
| `enabled` | no | `false` to switch a source off without deleting it |

### REST API options (`type: rest_api`)

```yaml
base_url: https://api.vendor.com
endpoint: /v1/things
params: {status: active}            # static query parameters
auth:
  type: bearer                       # bearer | api_key | basic | none
  token_env: VENDOR_TOKEN            # secret is read from the environment
  header: X-API-Key                  # api_key only
  username_env: VENDOR_USER          # basic only
pagination:
  type: page                         # page | offset | cursor | none
  page_param: page                   # page
  size_param: page_size              # page
  start_page: 1                      # page
  limit_param: limit                 # offset / cursor
  offset_param: offset               # offset
  cursor_param: cursor               # cursor
  next_cursor_field: meta.next       # cursor (dotted paths supported)
  has_more_field: has_more           # page (otherwise: stop on a short page)
  data_field: data                   # where the record list lives in the response
  page_size: 100
  max_pages: 100000                  # safety valve
data_field: results                  # for pagination: none
incremental:
  param: updated_since               # query parameter that receives the watermark
  cursor_field: updated_at           # column whose max value becomes the next watermark
timeout: 30
max_retries: 5                       # retried on 429 / 5xx / connection errors
backoff_seconds: 0.5                 # exponential backoff with jitter; Retry-After wins
requests_per_second: 10              # client-side rate limit
```

### File options (`type: file`)

```yaml
path: ./data/landing/invoices        # or s3://bucket/landing/invoices
pattern: "invoices_*.csv"
format: csv                          # csv | xlsx | json | jsonl | parquet (default: file extension)
read_options: {sep: ";"}             # passed through to pandas
```

Every file is hashed (SHA-256) and recorded in `meta.file_manifest`, so a file is processed
exactly once even if it is delivered again under a different name. Use `--full-refresh` to
reprocess everything.

## 2. Data contract

```yaml
contract:
  rename: {cust_no: customer_id}     # applied after automatic snake_case of headers
  columns:
    customer_id: {type: string, required: true, transforms: [strip, upper]}
    amount:      {type: decimal, transforms: [remove_thousands_separator]}
    country:     {type: string, transforms: [country_code]}
    status:      {type: string, accepted_values: [open, closed]}
    invoice_date: {type: date, format: "%d/%m/%Y"}
  rules:
    - {expr: "amount >= 0", reason: "negative amount"}
  dedupe: {keys: [customer_id], order_by: updated_at}
```

**Types:** `string`, `int`, `float`, `decimal` (rounded to 2 dp), `bool`, `date`, `timestamp` (UTC).

**Transforms:** `strip`, `lower`, `upper`, `title`, `snake_case`, `email`, `phone`,
`country_code`, `remove_thousands_separator`.

**What happens to bad values:**

| Situation | Outcome |
|---|---|
| Invalid value in an optional column | Set to NULL and counted in task metrics (`nullified_values`) |
| Missing or invalid value in a `required` column | Row quarantined |
| A `rules` expression evaluates to false | Row quarantined |
| A column not mentioned in the contract (schema drift) | Kept as text and added to the table automatically |

## 3. Nested arrays → child tables

```yaml
children:
  - field: items                     # array inside each parent record
    target: raw.order_items
    parent_keys: [order_id]          # copied from the parent into every child row
    primary_key: [order_id, line_number]
    contract: {...}                  # children get their own contract
```

When a parent is re-loaded, its children are replaced as a set, so deleted line items disappear
correctly. Children of quarantined parents are dropped.

## 4. History (SCD Type 2)

```yaml
snapshots:
  - name: accounts_snapshot
    source_table: raw.accounts
    unique_key: account_id
    updated_at: updated_at           # optional: use the source's change timestamp
    columns: [name, owner]           # carried along, not change-tracked
    check_cols: [plan, mrr, status]  # a change here creates a new version
```

## 5. Model and test

```sql
-- sql/marts/mart_ticket_sla.sql
SELECT priority, count(*) AS tickets, avg(resolution_hours) AS avg_resolution_hours
FROM {{ source('raw', 'tickets') }}
GROUP BY priority
```

```yaml
# config/quality.yml
- table: raw.tickets
  tests:
    - {type: unique, column: ticket_id}
    - {type: freshness, column: updated_at, max_age_hours: 24, severity: warn}
```

Run `datapulse lineage` to confirm the model is wired in, then run `datapulse run`.
