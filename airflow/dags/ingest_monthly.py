"""Monthly pipeline: ingest one month into bronze, clean it into silver with Spark.

Runs once per month (@monthly). catchup=True backfills every month of 2022 one after another.
"""
import json
import os
from datetime import timedelta

import pendulum
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator

LAKE = os.environ.get("LAKE_ROOT", "/lake")
INGESTION_URL = os.environ.get("INGESTION_URL", "http://ingestion:8000")

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="ingest_monthly",
    description="Source file -> bronze (ingestion service) -> silver (Spark clean job)",
    schedule="@monthly",
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2022, 12, 31, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["fuel-prices", "bronze", "silver"],
) as dag:

    @task
    def ingest(data_interval_start=None) -> dict:
        y, m = data_interval_start.year, data_interval_start.month
        resp = requests.post(f"{INGESTION_URL}/ingest", params={"year": y, "month": m}, timeout=1800)
        resp.raise_for_status()
        return resp.json()

    @task
    def validate_bronze(manifest: dict) -> None:
        if manifest["rows_written"] <= 0:
            raise ValueError(f"no rows ingested for {manifest['period']}")
        print(f"bronze ok: {manifest['rows_written']} rows for {manifest['period']}")

    spark_clean = BashOperator(
        task_id="spark_clean",
        bash_command=(
            "bash /opt/pipeline/bin/submit.sh /opt/pipeline/jobs/clean.py "
            "--year {{ data_interval_start.year }} --month {{ data_interval_start.month }}"
        ),
        execution_timeout=timedelta(minutes=30),
    )

    @task
    def validate_silver(data_interval_start=None) -> None:
        period = data_interval_start.strftime("%Y-%m")
        with open(f"{LAKE}/silver/_quality/{period}.json") as fh:
            report = json.load(fh)
        rows = report["rows_out"]
        # quality gate: enough rows, and most stations report a valid diesel price
        if rows < 100_000:
            raise ValueError(f"only {rows} rows in silver for {period}")
        if report["diesel_valid"] / rows < 0.9:
            raise ValueError(f"too many invalid diesel prices in {period}")
        print(json.dumps(report, indent=2))

    manifest = ingest()
    validate_bronze(manifest) >> spark_clean >> validate_silver()
