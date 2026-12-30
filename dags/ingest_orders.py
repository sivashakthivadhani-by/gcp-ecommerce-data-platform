"""Every 30 minutes: extract the orders changed in this run's data interval.

The window comes from the data interval, never from the clock, so reruns and
backfills fetch exactly the same range:
  airflow backfill create --dag-id ingest_orders --from-date 2026-12-01 --to-date 2026-12-15
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import DAG, Asset
from airflow.timetables.interval import CronDataIntervalTimetable

from platform_common import DEFAULT_ARGS, PROJECT, REGION

ORDERS_RAW = Asset("orders_raw")

with DAG(
    dag_id="ingest_orders",
    schedule=CronDataIntervalTimetable("*/30 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 30),
    catchup=True,  # intervals missed during an outage are extracted afterwards
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "orders"],
) as dag:
    CloudRunExecuteJobOperator(
        task_id="extract",
        project_id=PROJECT,
        region=REGION,
        job_name="orders-extractor",
        # Two slots at 2 requests/s each keep the total under the API's limit of 5,
        # however many runs a backfill starts.
        pool="orders_api",
        retries=3,
        execution_timeout=timedelta(minutes=30),
        overrides={
            "container_overrides": [
                {
                    "env": [
                        {"name": "WINDOW_START", "value": "{{ data_interval_start.isoformat() }}"},
                        {"name": "WINDOW_END", "value": "{{ data_interval_end.isoformat() }}"},
                        {"name": "RUN_ID", "value": "{{ run_id }}"},
                        {"name": "FAIL_AFTER_PAGE", "value": "{{ dag_run.conf.get('fail_after_page', 0) }}"},
                        {"name": "PAGE_SIZE", "value": "{{ dag_run.conf.get('page_size', 500) }}"},
                    ]
                }
            ]
        },
        outlets=[ORDERS_RAW],
    )
