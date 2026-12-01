"""Build a self-contained static HTML dashboard from the warehouse marts.

`datapulse dashboard --out site` writes ``site/index.html``: no server, no CDN,
all data embedded. GitHub Actions rebuilds and publishes it to GitHub Pages
after every pipeline run (see ``.github/workflows/pages.yml``).
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timezone
from pathlib import Path

from datapulse.warehouse.duckdb_warehouse import Warehouse


def _records(wh: Warehouse, sql: str) -> list[dict]:
    df = wh.query_df(sql)
    out = []
    for row in df.to_dict(orient="records"):
        clean = {}
        for k, v in row.items():
            if isinstance(v, (datetime, date)):
                v = v.isoformat()[:10]
            elif hasattr(v, "isoformat"):
                v = str(v)[:10]
            elif isinstance(v, float) and math.isnan(v):
                v = None
            elif hasattr(v, "item"):
                v = v.item()
            clean[k] = v
        out.append(clean)
    return out


def collect(wh: Warehouse) -> dict:
    as_of = wh.scalar("SELECT max(as_of_date) FROM meta.pipeline_runs WHERE status = 'success'")
    last_run = wh.scalar("SELECT run_id FROM meta.pipeline_runs WHERE status = 'success' ORDER BY started_at DESC LIMIT 1")
    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "as_of": str(as_of)[:10] if as_of else None,
        "kpis": _records(
            wh,
            """
            WITH m AS (SELECT max(date_trunc('month', order_date)) AS cur FROM marts.mart_daily_revenue)
            SELECT
              (SELECT round(sum(net_revenue_usd)) FROM marts.mart_daily_revenue, m WHERE date_trunc('month', order_date) = m.cur) AS revenue_month,
              (SELECT round(sum(net_revenue_usd)) FROM marts.mart_daily_revenue, m
                 WHERE date_trunc('month', order_date) = m.cur - INTERVAL 1 MONTH) AS revenue_prev_month,
              (SELECT CAST(sum(orders) AS INTEGER) FROM marts.mart_daily_revenue, m WHERE date_trunc('month', order_date) = m.cur) AS orders_month,
              (SELECT round(avg(total_usd)) FROM marts.fct_orders, m WHERE is_revenue AND date_trunc('month', order_date) = m.cur) AS aov_month,
              (SELECT round(sum(balance_usd)) FROM marts.mart_ar_aging) AS ar_outstanding,
              (SELECT round(sum(balance_usd)) FROM marts.mart_ar_aging WHERE days_overdue > 90) AS ar_90_plus,
              (SELECT count(*) FROM marts.mart_customer_ltv WHERE total_orders > 0) AS paying_customers,
              (SELECT round(sum(net_revenue_usd)) FROM marts.mart_daily_revenue) AS revenue_total
            """,
        )[0],
        "monthly": _records(
            wh,
            """
            SELECT strftime(order_date, '%Y-%m') AS month, round(sum(net_revenue_usd)) AS revenue,
                   CAST(sum(orders) AS INTEGER) AS orders, CAST(sum(new_customers) AS INTEGER) AS new_customers,
                   round(sum(gross_margin_usd)) AS margin
            FROM marts.mart_daily_revenue GROUP BY 1 ORDER BY 1
            """,
        ),
        "by_country": _records(
            wh,
            """
            SELECT country, round(sum(net_revenue_usd)) AS revenue, CAST(sum(orders) AS INTEGER) AS orders
            FROM marts.mart_daily_revenue
            WHERE order_date > (SELECT max(order_date) FROM marts.mart_daily_revenue) - INTERVAL 12 MONTH
            GROUP BY 1 ORDER BY 2 DESC
            """,
        ),
        "ar": _records(
            wh,
            """
            SELECT ageing_bucket AS bucket, count(*) AS invoices, round(sum(balance_usd)) AS outstanding
            FROM marts.mart_ar_aging GROUP BY 1 ORDER BY 1
            """,
        ),
        "marketing": _records(
            wh,
            """
            SELECT channel, round(sum(spend_usd)) AS spend, CAST(sum(new_customers) AS INTEGER) AS new_customers,
                   round(sum(spend_usd) / nullif(sum(new_customers), 0)) AS cac,
                   round(sum(first_90d_revenue_usd) / nullif(sum(spend_usd), 0), 2) AS roas
            FROM marts.mart_marketing_roi
            WHERE month > (SELECT max(month) FROM marts.mart_marketing_roi) - INTERVAL 6 MONTH
            GROUP BY 1 ORDER BY cac
            """,
        ),
        "rfm": _records(
            wh,
            """
            SELECT rfm_segment AS segment, count(*) AS customers, round(sum(lifetime_value_usd)) AS ltv
            FROM marts.mart_customer_ltv GROUP BY 1 ORDER BY 3 DESC
            """,
        ),
        "cohorts": _records(
            wh,
            """
            SELECT strftime(cohort_month, '%Y-%m') AS cohort, months_since_first_order AS m, cohort_customers AS size,
                   retention_rate AS rate
            FROM marts.mart_cohort_retention
            WHERE cohort_month >= (SELECT max(cohort_month) FROM marts.mart_cohort_retention) - INTERVAL 11 MONTH
              AND months_since_first_order BETWEEN 1 AND 11
            ORDER BY 1, 2
            """,
        ),
        "top_customers": _records(
            wh,
            """
            SELECT customer_id, full_name, country, segment, total_orders, round(lifetime_value_usd) AS ltv, rfm_segment
            FROM marts.mart_customer_ltv ORDER BY lifetime_value_usd DESC LIMIT 10
            """,
        ),
        "runs": _records(
            wh,
            """
            SELECT run_id, status, as_of_date, round(epoch(finished_at - started_at), 2) AS seconds
            FROM meta.pipeline_runs ORDER BY started_at
            """,
        ),
        "tasks": _records(
            wh,
            f"""
            SELECT task, status, attempts, round(duration_s, 2) AS seconds,
                   CAST(json_extract(metrics, '$.extracted') AS BIGINT) AS extracted,
                   CAST(json_extract(metrics, '$.loaded') AS BIGINT) AS inserted,
                   CAST(json_extract(metrics, '$.updated') AS BIGINT) AS updated,
                   CAST(json_extract(metrics, '$.quarantined') AS BIGINT) AS quarantined
            FROM meta.task_runs WHERE run_id = '{last_run}' ORDER BY started_at
            """,
        )
        if last_run
        else [],
        "dq": _records(
            wh,
            f"""
            SELECT table_name, check_name, check_type, severity, status, failing_rows
            FROM meta.dq_results WHERE run_id = '{last_run}' ORDER BY status DESC, table_name
            """,
        )
        if last_run
        else [],
        "quarantine": _records(wh, "SELECT source, reason, count(*) AS rows FROM meta.quarantine GROUP BY 1, 2 ORDER BY 3 DESC"),
        "watermarks": _records(wh, "SELECT source, cursor_field, value FROM meta.watermarks ORDER BY 1"),
        "row_counts": _records(
            wh,
            """
            SELECT table_schema || '.' || table_name AS name, table_type
            FROM information_schema.tables WHERE table_schema IN ('raw', 'snapshots', 'staging', 'marts')
            ORDER BY table_schema, table_name
            """,
        ),
    }


def build_dashboard(warehouse_path: str, out_dir: str | Path, repo_url: str = "") -> Path:
    wh = Warehouse(warehouse_path)
    try:
        data = collect(wh)
        for t in data["row_counts"]:
            t["rows"] = wh.scalar(f"SELECT count(*) FROM {t['name']}")
    finally:
        wh.close()
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    html = TEMPLATE.replace("__DATA__", json.dumps(data, default=str).replace("</", "<\\/")).replace("__REPO__", repo_url)
    path = out / "index.html"
    path.write_text(html, encoding="utf-8")
    return path


TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>DataPulse - Live ELT Demo Dashboard</title>
<style>
:root {
  color-scheme: light;
  --bg: #f6f6f4; --surface-1: #ffffff; --border: #e4e4e0; --grid: #ececea;
  --text-primary: #191919; --text-secondary: #666666; --text-muted: #8a8a8a;
  --series-1: #257de0; --series-2: #f47230;
  --seq-0: #f3f8fe; --seq-1: #cce3fd; --seq-2: #9dc8f7; --seq-3: #6aabf1; --seq-4: #338ced; --seq-5: #2370cd; --seq-6: #1757ac; --seq-7: #0e3d7e;
  --good: #0a7d1d; --warn: #9a6400; --critical: #c42f30;
  --tip-bg: #191919; --tip-text: #f5f5f5;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --bg: #111111; --surface-1: #191919; --border: #2c2c2c; --grid: #262626;
    --text-primary: #efefef; --text-secondary: #9c9c9c; --text-muted: #7a7a7a;
    --series-1: #338ced; --series-2: #e76624;
    --seq-0: #1d2633; --seq-1: #0e3d7e; --seq-2: #1757ac; --seq-3: #2370cd; --seq-4: #338ced; --seq-5: #6aabf1; --seq-6: #9dc8f7; --seq-7: #cce3fd;
    --good: #0aac23; --warn: #fbb315; --critical: #eb6263;
    --tip-bg: #efefef; --tip-text: #191919;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--text-primary);
  font: 14px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; }
header { padding: 28px 32px 8px; max-width: 1280px; margin: 0 auto; }
header h1 { margin: 0 0 4px; font-size: 24px; letter-spacing: -0.01em; }
header p { margin: 0; color: var(--text-secondary); max-width: 860px; }
.meta { display: flex; gap: 16px; flex-wrap: wrap; margin-top: 12px; color: var(--text-secondary); font-size: 13px; }
.meta a { color: var(--series-1); text-decoration: none; }
.pill { display: inline-flex; align-items: center; gap: 6px; padding: 2px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--surface-1); }
.dot { width: 8px; height: 8px; border-radius: 50%; background: var(--good); }
nav { max-width: 1280px; margin: 12px auto 0; padding: 0 32px; display: flex; gap: 6px; }
nav button { font: inherit; padding: 6px 14px; border-radius: 8px; border: 1px solid var(--border); background: var(--surface-1); color: var(--text-secondary); cursor: pointer; }
nav button[aria-selected="true"] { color: var(--text-primary); border-color: var(--text-secondary); font-weight: 600; }
main { max-width: 1280px; margin: 0 auto; padding: 16px 32px 48px; }
.grid { display: grid; grid-template-columns: repeat(12, 1fr); gap: 16px; }
.card { background: var(--surface-1); border: 1px solid var(--border); border-radius: 12px; padding: 18px 20px; min-width: 0; }
.card h2 { margin: 0; font-size: 15px; }
.card .sub { margin: 2px 0 12px; color: var(--text-secondary); font-size: 12.5px; }
.span-3 { grid-column: span 3; } .span-4 { grid-column: span 4; } .span-5 { grid-column: span 5; }
.span-6 { grid-column: span 6; } .span-7 { grid-column: span 7; } .span-8 { grid-column: span 8; } .span-12 { grid-column: span 12; }
@media (max-width: 960px) { .span-3, .span-4 { grid-column: span 6; } .span-5, .span-6, .span-7, .span-8 { grid-column: span 12; } }
@media (max-width: 560px) { .span-3, .span-4 { grid-column: span 12; } header, nav, main { padding-left: 16px; padding-right: 16px; } }
.kpi .label { color: var(--text-secondary); font-size: 12.5px; }
.kpi .value { font-size: 28px; font-weight: 650; letter-spacing: -0.02em; margin-top: 4px; font-variant-numeric: tabular-nums; }
.kpi .delta { font-size: 12.5px; color: var(--text-secondary); margin-top: 2px; }
.delta .up { color: var(--good); } .delta .down { color: var(--critical); }
svg text { fill: var(--text-secondary); font-size: 11px; font-variant-numeric: tabular-nums; }
svg .val { fill: var(--text-primary); font-weight: 600; }
.axis line, .gridline { stroke: var(--grid); }
.hit { fill: transparent; cursor: default; }
.bar { fill: var(--series-1); }
.bar.dim { opacity: .45; }
.hovered .bar, .bar.active { fill: var(--seq-6); }
table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid var(--border); white-space: nowrap; }
th { color: var(--text-secondary); font-weight: 500; font-size: 12px; }
td.num, th.num { text-align: right; }
.scroll { overflow-x: auto; }
.status { display: inline-flex; align-items: center; gap: 5px; font-weight: 500; }
.status.pass, .status.success { color: var(--good); } .status.warn { color: var(--warn); } .status.fail, .status.failed { color: var(--critical); }
.legend { display: flex; gap: 14px; flex-wrap: wrap; color: var(--text-secondary); font-size: 12px; margin-top: 8px; align-items: center; }
.swatch { display: inline-block; width: 10px; height: 10px; border-radius: 3px; vertical-align: -1px; margin-right: 4px; }
.ramp { display: inline-flex; } .ramp span { width: 18px; height: 10px; }
#tip { position: fixed; pointer-events: none; z-index: 10; background: var(--tip-bg); color: var(--tip-text); padding: 8px 10px; border-radius: 8px;
  font-size: 12px; line-height: 1.45; opacity: 0; transition: opacity .08s; max-width: 260px; box-shadow: 0 4px 16px rgba(0,0,0,.18); }
#tip b { font-weight: 600; }
.flow { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin: 6px 0 2px; }
.flow span { padding: 6px 12px; border-radius: 8px; border: 1px solid var(--border); background: var(--bg); font-size: 12.5px; }
.flow i { color: var(--text-muted); font-style: normal; }
code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; background: var(--bg); padding: 1px 5px; border-radius: 4px; }
footer { max-width: 1280px; margin: 0 auto; padding: 0 32px 40px; color: var(--text-muted); font-size: 12.5px; }
[hidden] { display: none !important; }
</style>
</head>
<body>
<header>
  <h1>DataPulse: live ELT pipeline demo</h1>
  <p>Every number on this page was produced by the pipeline running on GitHub Actions. It extracts from a mock SaaS API (customers, orders, payments, FX)
     and ERP/marketing CSV files, cleans and validates the data, loads a DuckDB warehouse, builds SQL marts and runs data-quality checks.
     A full load is followed by an incremental load one month later.</p>
  <div class="meta">
    <span class="pill"><span class="dot"></span><span id="runStatus">Pipeline healthy</span></span>
    <span>Business date: <b id="asOf"></b></span>
    <span>Built: <span id="generated"></span></span>
    <a href="__REPO__">Source code on GitHub &rarr;</a>
  </div>
</header>
<nav role="tablist">
  <button role="tab" aria-selected="true" data-tab="business">Business KPIs</button>
  <button role="tab" aria-selected="false" data-tab="customers">Customers &amp; marketing</button>
  <button role="tab" aria-selected="false" data-tab="pipeline">Pipeline &amp; data quality</button>
</nav>
<main>
  <section data-panel="business" class="grid">
    <div class="card kpi span-3"><div class="label">Net revenue, latest month</div><div class="value" id="k1"></div><div class="delta" id="k1d"></div></div>
    <div class="card kpi span-3"><div class="label">Orders, latest month</div><div class="value" id="k2"></div><div class="delta" id="k2d"></div></div>
    <div class="card kpi span-3"><div class="label">Accounts receivable outstanding</div><div class="value" id="k3"></div><div class="delta" id="k3d"></div></div>
    <div class="card kpi span-3"><div class="label">Paying customers</div><div class="value" id="k4"></div><div class="delta" id="k4d"></div></div>
    <div class="card span-8"><h2>Net revenue by month</h2><p class="sub">USD, completed &amp; shipped orders, converted at the daily FX rate</p><div id="cMonthly"></div></div>
    <div class="card span-4"><h2>Revenue by country</h2><p class="sub">Last 12 months, USD</p><div id="cCountry"></div></div>
    <div class="card span-6"><h2>Accounts receivable ageing</h2><p class="sub">Outstanding balance by days past due (net-30 terms)</p><div id="cAr"></div></div>
    <div class="card span-6"><h2>New customers by month</h2><p class="sub">Customers placing their first order</p><div id="cNew"></div></div>
  </section>

  <section data-panel="customers" class="grid" hidden>
    <div class="card span-7"><h2>Monthly cohort retention</h2><p class="sub">Share of each first-purchase cohort that ordered again N months later</p>
      <div class="scroll" id="cCohort"></div>
      <div class="legend"><span>Retention</span><span class="ramp"><span style="background:var(--seq-0)"></span><span style="background:var(--seq-1)"></span><span style="background:var(--seq-2)"></span><span style="background:var(--seq-3)"></span><span style="background:var(--seq-4)"></span><span style="background:var(--seq-5)"></span><span style="background:var(--seq-6)"></span><span style="background:var(--seq-7)"></span></span><span id="rampMax"></span></div></div>
    <div class="card span-5"><h2>Customer value segments (RFM)</h2><p class="sub">Lifetime value by recency / frequency / monetary segment, USD</p><div id="cRfm"></div></div>
    <div class="card span-6"><h2>Customer acquisition cost by channel</h2><p class="sub">Last 6 months: spend &divide; new customers, USD</p><div id="cCac"></div></div>
    <div class="card span-6"><h2>Marketing efficiency</h2><p class="sub">Last 6 months. ROAS = revenue from acquired customers in their first 90 days &divide; spend</p><div class="scroll" id="tMarketing"></div></div>
    <div class="card span-12"><h2>Top customers by lifetime value</h2><p class="sub">From <code>marts.mart_customer_ltv</code></p><div class="scroll" id="tTop"></div></div>
  </section>

  <section data-panel="pipeline" class="grid" hidden>
    <div class="card span-12"><h2>How the data got here</h2><p class="sub">Medallion architecture, with each stage run by the DataPulse DAG executor</p>
      <div class="flow"><span>SaaS APIs + CSV drops</span><i>&rarr;</i><span>Bronze (raw JSONL)</span><i>&rarr;</i><span>Contract cleaning + quarantine</span><i>&rarr;</i>
      <span>Silver (Parquet)</span><i>&rarr;</i><span>Warehouse upsert</span><i>&rarr;</i><span>SCD2 snapshot</span><i>&rarr;</i><span>SQL models</span><i>&rarr;</i><span>DQ gate</span><i>&rarr;</i><span>Gold + this page</span></div></div>
    <div class="card span-7"><h2>Latest run: tasks</h2><p class="sub" id="lastRunId"></p><div class="scroll" id="tTasks"></div></div>
    <div class="card span-5"><h2>Run history</h2><p class="sub">Run 1 = full load, run 2 = incremental</p><div class="scroll" id="tRuns"></div>
      <h2 style="margin-top:18px">Incremental watermarks</h2><p class="sub">The high-water mark each source resumes from</p><div class="scroll" id="tWm"></div></div>
    <div class="card span-7"><h2>Data-quality checks</h2><p class="sub" id="dqSummary"></p><div class="scroll" id="tDq"></div></div>
    <div class="card span-5"><h2>Quarantined records</h2><p class="sub">Rows that broke a data contract, kept with the reason instead of being dropped</p><div class="scroll" id="tQ"></div>
      <h2 style="margin-top:18px">Warehouse objects</h2><p class="sub">Row counts per table / view</p><div class="scroll" id="tObjects" style="max-height:340px;overflow-y:auto"></div></div>
  </section>
</main>
<footer>DataPulse is an open-source portfolio project. The data is synthetic, generated deterministically by the bundled mock API, and deliberately messy.</footer>
<div id="tip" role="tooltip"></div>
<script>
const D = __DATA__;
const $ = (id) => document.getElementById(id);
const fmtUsd = (v) => v == null ? "-" : (Math.abs(v) >= 1e6 ? "$" + (v / 1e6).toFixed(2) + "M" : Math.abs(v) >= 1e4 ? "$" + Math.round(v / 1e3) + "k" : "$" + Math.round(v).toLocaleString());
const fmtUsdFull = (v) => v == null ? "-" : "$" + Math.round(v).toLocaleString();
const fmtInt = (v) => v == null ? "-" : Math.round(v).toLocaleString();
const pct = (v) => v == null ? "-" : (v * 100).toFixed(1) + "%";
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const NS = "http://www.w3.org/2000/svg";
const tip = $("tip");
function showTip(e, html) { tip.innerHTML = html; tip.style.opacity = 1; moveTip(e); }
function moveTip(e) { const w = tip.offsetWidth, h = tip.offsetHeight; let x = e.clientX + 14, y = e.clientY - h - 10;
  if (x + w > innerWidth - 8) x = e.clientX - w - 14; if (y < 8) y = e.clientY + 16; tip.style.left = x + "px"; tip.style.top = y + "px"; }
function hideTip() { tip.style.opacity = 0; }
function el(tag, attrs, parent) { const n = document.createElementNS(NS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); if (parent) parent.appendChild(n); return n; }
function niceMax(v) { if (v <= 0) return 1; const p = Math.pow(10, Math.floor(Math.log10(v))); const f = v / p; return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p; }
// rounded-top bar path anchored to the baseline
function barPath(x, y, w, h, r) { r = Math.min(r, w / 2, h); if (h <= 0) return ""; return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`; }
function hbarPath(x, y, w, h, r) { r = Math.min(r, h / 2, w); if (w <= 0) return ""; return `M${x},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h - r}Q${x + w},${y + h} ${x + w - r},${y + h}H${x}Z`; }

function columnChart(target, rows, key, labelKey, tipFn, opts = {}) {
  const host = $(target); host.innerHTML = "";
  const W = host.clientWidth || 700, H = opts.height || 260, m = { t: 10, r: 8, b: 26, l: 52 };
  const svg = el("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": opts.label || "" }, host);
  const max = niceMax(Math.max(...rows.map((r) => r[key] || 0)));
  const iw = W - m.l - m.r, ih = H - m.t - m.b, step = iw / rows.length, bw = Math.max(2, Math.min(28, step - 2));
  for (let i = 0; i <= 4; i++) { const y = m.t + ih - (ih * i) / 4; el("line", { x1: m.l, x2: W - m.r, y1: y, y2: y, class: "gridline" }, svg);
    el("text", { x: m.l - 8, y: y + 4, "text-anchor": "end" }, svg).textContent = fmtUsd((max * i) / 4).replace("$", opts.money === false ? "" : "$"); }
  const every = Math.ceil(rows.length / Math.max(1, Math.floor(iw / 58)));
  rows.forEach((r, i) => {
    const h = (ih * (r[key] || 0)) / max, x = m.l + i * step + (step - bw) / 2, y = m.t + ih - h;
    const g = el("g", {}, svg);
    el("path", { d: barPath(x, y, bw, h, 4), class: "bar" + (opts.highlightLast && i === rows.length - 1 ? " active" : "") }, g);
    const hit = el("rect", { x: m.l + i * step, y: m.t, width: step, height: ih, class: "hit" }, g);
    hit.addEventListener("mouseenter", (e) => { g.classList.add("hovered"); showTip(e, tipFn(r)); });
    hit.addEventListener("mousemove", moveTip);
    hit.addEventListener("mouseleave", () => { g.classList.remove("hovered"); hideTip(); });
    if ((rows.length - 1 - i) % every === 0) el("text", { x: m.l + i * step + step / 2, y: H - 8, "text-anchor": "middle" }, svg).textContent = r[labelKey];
  });
}

function barList(target, rows, key, labelKey, tipFn, fmt = fmtUsd) {
  const host = $(target); host.innerHTML = "";
  const W = host.clientWidth || 400, rowH = 30, lw = Math.min(150, W * 0.34), vw = 64, H = rows.length * rowH + 4;
  const svg = el("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: "img" }, host);
  const max = Math.max(...rows.map((r) => r[key] || 0)) || 1, iw = W - lw - vw;
  rows.forEach((r, i) => {
    const y = i * rowH + 6, w = (iw * (r[key] || 0)) / max, g = el("g", {}, svg);
    el("text", { x: 0, y: y + 13 }, g).textContent = r[labelKey];
    el("path", { d: hbarPath(lw, y, w, 18, 4), class: "bar" }, g);
    el("text", { x: lw + w + 8, y: y + 13, class: "val" }, g).textContent = fmt(r[key]);
    const hit = el("rect", { x: 0, y: y - 6, width: W, height: rowH, class: "hit" }, g);
    hit.addEventListener("mouseenter", (e) => { g.classList.add("hovered"); showTip(e, tipFn(r)); });
    hit.addEventListener("mousemove", moveTip);
    hit.addEventListener("mouseleave", () => { g.classList.remove("hovered"); hideTip(); });
  });
}

function heatmap(target, rows) {
  const host = $(target); host.innerHTML = "";
  const cohorts = [...new Set(rows.map((r) => r.cohort))], months = Array.from({ length: 11 }, (_, i) => i + 1);
  const max = Math.max(...rows.map((r) => r.rate), 0.01); $("rampMax").textContent = "0% to " + pct(max);
  const cell = 34, gap = 2, lw = 64, top = 22, W = lw + months.length * (cell + gap), H = top + cohorts.length * (cell * 0.72 + gap);
  const svg = el("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: "img" }, host);
  months.forEach((mo, j) => { el("text", { x: lw + j * (cell + gap) + cell / 2, y: 13, "text-anchor": "middle" }, svg).textContent = "M" + mo; });
  const lookup = {}; rows.forEach((r) => (lookup[r.cohort + "|" + r.m] = r));
  const ch = cell * 0.72;
  cohorts.forEach((c, i) => {
    const y = top + i * (ch + gap); el("text", { x: 0, y: y + ch / 2 + 4 }, svg).textContent = c;
    months.forEach((mo, j) => {
      const r = lookup[c + "|" + mo]; if (!r) return;
      const lvl = Math.min(7, Math.round((r.rate / max) * 7));
      const rect = el("rect", { x: lw + j * (cell + gap), y, width: cell, height: ch, rx: 3, fill: `var(--seq-${lvl})` }, svg);
      rect.addEventListener("mouseenter", (e) => showTip(e, `<b>${c} cohort, month ${mo}</b><br>${pct(r.rate)} active<br>${fmtInt(Math.round(r.rate * r.size))} of ${fmtInt(r.size)} customers`));
      rect.addEventListener("mousemove", moveTip); rect.addEventListener("mouseleave", hideTip);
    });
  });
}

function table(target, rows, cols) {
  const head = cols.map((c) => `<th class="${c.num ? "num" : ""}">${esc(c.label)}</th>`).join("");
  const body = rows.map((r) => "<tr>" + cols.map((c) => `<td class="${c.num ? "num" : ""}">${c.fmt ? c.fmt(r[c.key], r) : esc(r[c.key])}</td>`).join("") + "</tr>").join("");
  $(target).innerHTML = `<table><thead><tr>${head}</tr></thead><tbody>${body || '<tr><td colspan="9">No rows</td></tr>'}</tbody></table>`;
}
const statusCell = (v) => { const icon = { pass: "&#10003;", success: "&#10003;", warn: "&#9888;", fail: "&#10007;", failed: "&#10007;", skipped: "&ndash;" }[v] || ""; return `<span class="status ${esc(v)}">${icon} ${esc(v)}</span>`; };

function render() {
  const k = D.kpis, last = D.monthly[D.monthly.length - 1] || {}, prev = D.monthly[D.monthly.length - 2] || {};
  $("asOf").textContent = D.as_of || "-"; $("generated").textContent = D.generated_at;
  const delta = (a, b, label) => { if (!b) return ""; const d = (a - b) / b; return `<span class="${d >= 0 ? "up" : "down"}">${d >= 0 ? "&#9650;" : "&#9660;"} ${Math.abs(d * 100).toFixed(1)}%</span> vs ${label}`; };
  $("k1").textContent = fmtUsd(k.revenue_month); $("k1d").innerHTML = delta(k.revenue_month, k.revenue_prev_month, prev.month || "previous month");
  $("k2").textContent = fmtInt(k.orders_month); $("k2d").innerHTML = `AOV ${fmtUsdFull(k.aov_month)} &middot; ${last.month || ""}`;
  $("k3").textContent = fmtUsd(k.ar_outstanding); $("k3d").innerHTML = `<span class="down">${fmtUsd(k.ar_90_plus)}</span> more than 90 days overdue`;
  $("k4").textContent = fmtInt(k.paying_customers); $("k4d").innerHTML = `${fmtUsd(k.revenue_total)} lifetime net revenue`;

  columnChart("cMonthly", D.monthly, "revenue", "month",
    (r) => `<b>${r.month}</b><br>Net revenue ${fmtUsdFull(r.revenue)}<br>Gross margin ${fmtUsdFull(r.margin)}<br>${fmtInt(r.orders)} orders`, { label: "Net revenue by month" });
  barList("cCountry", D.by_country, "revenue", "country", (r) => `<b>${esc(r.country)}</b><br>${fmtUsdFull(r.revenue)}<br>${fmtInt(r.orders)} orders`);
  barList("cAr", D.ar.map((r) => ({ ...r, label: r.bucket.replace(/^\d\.\s*/, "") })), "outstanding", "label",
    (r) => `<b>${esc(r.label)}</b><br>${fmtUsdFull(r.outstanding)} outstanding<br>${fmtInt(r.invoices)} open invoices`);
  columnChart("cNew", D.monthly, "new_customers", "month", (r) => `<b>${r.month}</b><br>${fmtInt(r.new_customers)} new customers`, { money: false, height: 220 });

  heatmap("cCohort", D.cohorts);
  barList("cRfm", D.rfm, "ltv", "segment", (r) => `<b>${esc(r.segment)}</b><br>${fmtInt(r.customers)} customers<br>${fmtUsdFull(r.ltv)} lifetime value`);
  barList("cCac", D.marketing.filter((r) => r.cac != null), "cac", "channel", (r) => `<b>${esc(r.channel)}</b><br>CAC ${fmtUsdFull(r.cac)}<br>${fmtInt(r.new_customers)} new customers<br>Spend ${fmtUsdFull(r.spend)}`, fmtUsdFull);
  table("tMarketing", D.marketing, [
    { key: "channel", label: "Channel" }, { key: "spend", label: "Spend", num: true, fmt: fmtUsdFull },
    { key: "new_customers", label: "New customers", num: true, fmt: fmtInt }, { key: "cac", label: "CAC", num: true, fmt: fmtUsdFull },
    { key: "roas", label: "90-day ROAS", num: true, fmt: (v) => (v == null ? "-" : v.toFixed(2) + "x") }]);
  table("tTop", D.top_customers, [
    { key: "customer_id", label: "Customer" }, { key: "full_name", label: "Name" }, { key: "country", label: "Country" }, { key: "segment", label: "Segment" },
    { key: "total_orders", label: "Orders", num: true }, { key: "ltv", label: "Lifetime value", num: true, fmt: fmtUsdFull }, { key: "rfm_segment", label: "RFM segment" }]);

  const lastRun = D.runs[D.runs.length - 1]; $("lastRunId").innerHTML = lastRun ? `Run <code>${esc(lastRun.run_id)}</code>, business date ${esc(lastRun.as_of_date)}` : "";
  table("tTasks", D.tasks, [
    { key: "task", label: "Task", fmt: (v) => `<code>${esc(v)}</code>` }, { key: "status", label: "Status", fmt: statusCell },
    { key: "extracted", label: "Extracted", num: true, fmt: fmtInt }, { key: "inserted", label: "New", num: true, fmt: fmtInt },
    { key: "updated", label: "Updated", num: true, fmt: fmtInt }, { key: "quarantined", label: "Quarantined", num: true, fmt: fmtInt },
    { key: "seconds", label: "Seconds", num: true }]);
  table("tRuns", D.runs, [{ key: "run_id", label: "Run", fmt: (v) => `<code>${esc(v)}</code>` }, { key: "as_of_date", label: "As of" },
    { key: "status", label: "Status", fmt: statusCell }, { key: "seconds", label: "Seconds", num: true }]);
  table("tWm", D.watermarks, [{ key: "source", label: "Source" }, { key: "cursor_field", label: "Cursor" }, { key: "value", label: "Watermark", fmt: (v) => `<code>${esc(v)}</code>` }]);
  const passed = D.dq.filter((r) => r.status === "pass").length, warned = D.dq.filter((r) => r.status === "warn").length, failed = D.dq.filter((r) => r.status === "fail").length;
  $("dqSummary").textContent = `${passed} passed, ${warned} warning${warned === 1 ? "" : "s"}, ${failed} failed. Errors block publishing; warnings are logged for follow-up.`;
  if (failed) { $("runStatus").textContent = "Data-quality failures"; document.querySelector(".dot").style.background = "var(--critical)"; }
  table("tDq", D.dq, [{ key: "table_name", label: "Table" }, { key: "check_name", label: "Check" }, { key: "severity", label: "Severity" },
    { key: "status", label: "Result", fmt: statusCell }, { key: "failing_rows", label: "Failing rows", num: true, fmt: fmtInt }]);
  table("tQ", D.quarantine, [{ key: "source", label: "Source" }, { key: "reason", label: "Reason" }, { key: "rows", label: "Rows", num: true }]);
  table("tObjects", D.row_counts, [{ key: "name", label: "Object", fmt: (v) => `<code>${esc(v)}</code>` }, { key: "table_type", label: "Type", fmt: (v) => (v === "VIEW" ? "view" : "table") },
    { key: "rows", label: "Rows", num: true, fmt: fmtInt }]);
}

function selectTab(name) {
  const btn = document.querySelector(`nav button[data-tab="${name}"]`) || document.querySelector("nav button");
  document.querySelectorAll("nav button").forEach((x) => x.setAttribute("aria-selected", x === btn));
  document.querySelectorAll("[data-panel]").forEach((p) => (p.hidden = p.dataset.panel !== btn.dataset.tab));
  render();
}
document.querySelectorAll("nav button").forEach((b) => b.addEventListener("click", () => { history.replaceState(null, "", "#" + b.dataset.tab); selectTab(b.dataset.tab); }));
let t; addEventListener("resize", () => { clearTimeout(t); t = setTimeout(render, 150); });
selectTab(location.hash.slice(1));
</script>
</body>
</html>
"""
