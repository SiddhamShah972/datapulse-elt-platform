"""Apache Airflow DAG for DataPulse.

Drop this file into your Airflow `dags/` folder (with the `datapulse` package
installed in the Airflow image). Each pipeline stage becomes an Airflow task so
you get Airflow's scheduling, retries, SLAs, backfills and UI on top of the
same code that runs locally with `datapulse run`.

Extraction is split per source so one flaky vendor API does not block the
others, and `{{ ds }}` passes Airflow's logical date as the business date.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

CONFIG = "/opt/datapulse/config/pipeline.yml"
# DuckDB allows a single writer process, so warehouse-writing tasks share a 1-slot pool:
#   airflow pools set datapulse_warehouse 1 "DataPulse DuckDB writer"
# (Point the warehouse at MotherDuck/Postgres-compatible storage to lift this limit.)
POOL = "datapulse_warehouse"
SOURCES = ["crm_customers", "oms_orders", "billing_payments", "fx_rates", "erp_products", "marketing_spend"]


def datapulse(cmd: str) -> str:
    return f"datapulse --config {CONFIG} {cmd}"


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": True,
    "pool": POOL,
}

with DAG(
    dag_id="datapulse_elt",
    description="Daily ELT: SaaS APIs + ERP files -> lake -> warehouse -> marts",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 5 * * *",  # 05:00 UTC, before the business day starts
    catchup=False,
    max_active_runs=1,
    tags=["elt", "finance", "marketing"],
) as dag:
    extract = [
        BashOperator(
            task_id=f"extract_{source}",
            bash_command=datapulse(f"run --stages extract --sources {source} --as-of {{{{ ds }}}}"),
        )
        for source in SOURCES
    ]
    snapshot = BashOperator(task_id="snapshot_scd2", bash_command=datapulse("run --stages snapshot --as-of {{ ds }}"))
    transform = BashOperator(task_id="transform_models", bash_command=datapulse("run --stages transform --as-of {{ ds }}"))
    quality = BashOperator(task_id="data_quality", bash_command=datapulse("run --stages quality --as-of {{ ds }}"))
    publish = BashOperator(task_id="publish_gold", bash_command=datapulse("run --stages publish --as-of {{ ds }}"))

    extract >> snapshot >> transform >> quality >> publish
