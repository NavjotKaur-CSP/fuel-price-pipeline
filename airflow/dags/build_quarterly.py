"""Quarterly pipeline: aggregate silver into gold marts and load them into the warehouse.

Runs on 1 Jan / Apr / Jul / Oct for the quarter that just ended. It waits until all three
months of the quarter have been cleaned by the monthly DAG.
"""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.python import PythonSensor

LAKE = os.environ.get("LAKE_ROOT", "/lake")
MARTS = ["region_daily_price", "brand_quarterly", "station_features"]


def _quarter(dt):
    return dt.year, (dt.month - 1) // 3 + 1


def _months_ready(data_interval_start=None, **_):
    y, q = _quarter(data_interval_start)
    months = [3 * (q - 1) + i for i in (1, 2, 3)]
    return all(os.path.exists(f"{LAKE}/silver/_success/{y:04d}-{m:02d}") for m in months)


with DAG(
    dag_id="build_quarterly",
    description="Silver -> gold marts (Spark) -> PostgreSQL warehouse for the ML application",
    schedule="0 3 1 1,4,7,10 *",
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2022, 12, 31, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["fuel-prices", "gold", "warehouse"],
) as dag:

    wait_for_months = PythonSensor(
        task_id="wait_for_cleaned_months",
        python_callable=_months_ready,
        mode="reschedule",
        poke_interval=60,
        timeout=60 * 60 * 12,
    )

    @task
    def delete_snapshot(data_interval_start=None) -> str:
        y, q = _quarter(data_interval_start)
        snapshot = f"{y}Q{q}"
        hook = PostgresHook(postgres_conn_id="warehouse")
        for mart in MARTS:
            hook.run(f"DELETE FROM mart.{mart} WHERE snapshot_id = %s", parameters=(snapshot,))
        return snapshot

    spark_aggregate = BashOperator(
        task_id="spark_aggregate",
        bash_command=(
            "bash /opt/pipeline/bin/submit.sh /opt/pipeline/jobs/aggregate.py "
            "--year {{ data_interval_start.year }} "
            "--quarter {{ (data_interval_start.month - 1) // 3 + 1 }}"
        ),
        execution_timeout=timedelta(minutes=45),
    )

    @task
    def quality_check(snapshot: str) -> None:
        hook = PostgresHook(postgres_conn_id="warehouse")
        checks = {
            "region_daily_price has rows": f"SELECT count(*) > 0 FROM mart.region_daily_price WHERE snapshot_id='{snapshot}'",
            "brand_quarterly has 3 fuels": f"SELECT count(DISTINCT fuel) = 3 FROM mart.brand_quarterly WHERE snapshot_id='{snapshot}'",
            "station_features > 10k stations": f"SELECT count(*) > 10000 FROM mart.station_features WHERE snapshot_id='{snapshot}'",
            "prices plausible": f"SELECT coalesce(bool_and(avg_price BETWEEN 0.5 AND 3.0), false) FROM mart.region_daily_price WHERE snapshot_id='{snapshot}'",
        }
        failed = [name for name, sql in checks.items() if not hook.get_first(sql)[0]]
        if failed:
            raise ValueError(f"quality checks failed for {snapshot}: {failed}")
        print(f"all quality checks passed for {snapshot}")

    snapshot = delete_snapshot()
    wait_for_months >> snapshot >> spark_aggregate >> quality_check(snapshot)
