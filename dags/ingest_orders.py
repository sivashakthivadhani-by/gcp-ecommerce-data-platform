"""Every 30 minutes: extract the orders changed in this run's data interval.

The window comes from the data interval, never from the clock, so reruns and
backfills fetch exactly the same range:
  airflow backfill create --dag-id ingest_orders --from-date 2026-12-01 --to-date 2026-12-15
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import DAG, Asset, Param, get_current_context, task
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


@task
def daily_windows() -> list[dict]:
    """One extractor override per day of the requested range."""
    params = get_current_context()["params"]
    day, end = date.fromisoformat(params["from_date"]), date.fromisoformat(params["to_date"])
    overrides = []
    while day <= end:
        env = {
            "WINDOW_START": f"{day}T00:00:00Z",
            "WINDOW_END": f"{day + timedelta(days=1)}T00:00:00Z",
            "RUN_ID": f"backfill-{day}",
            "PAGE_SIZE": "1000",
            "FORCE": str(params["force"]).lower(),
        }
        overrides.append({"container_overrides": [{"env": [{"name": k, "value": v} for k, v in env.items()]}]})
        day += timedelta(days=1)
    return overrides


@task(outlets=[ORDERS_RAW])
def mark_for_processing() -> None:
    """Re-extracted windows must be processed again even though their names are unchanged."""
    params = get_current_context()["params"]
    start, end = date.fromisoformat(params["from_date"]), date.fromisoformat(params["to_date"])
    BigQueryHook(location=REGION).get_client(project_id=PROJECT).query(
        f"DELETE FROM `{PROJECT}.ops.file_log` WHERE source = 'orders' "
        f"AND SUBSTR(file, 15, 8) BETWEEN '{start:%Y%m%d}' AND '{end:%Y%m%d}'"
    ).result()


# airflow dags trigger backfill_orders --conf '{"from_date": "2026-12-01", "to_date": "2026-12-14"}'
with DAG(
    dag_id="backfill_orders",
    schedule=None,
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,  # no overlapping backfills
    default_args=DEFAULT_ARGS,
    params={
        "from_date": Param("2026-12-01", type="string", format="date"),
        "to_date": Param("2026-12-14", type="string", format="date"),
        "force": Param(True, type="boolean", description="Fetch again even if the window is published"),
    },
    tags=["ingestion", "orders", "backfill"],
):
    extracted = CloudRunExecuteJobOperator.partial(
        task_id="extract",
        project_id=PROJECT,
        region=REGION,
        job_name="orders-extractor",
        pool="orders_api",  # 2 in parallel at 2 requests/s each
        retries=3,
    ).expand(overrides=daily_windows())
    extracted >> mark_for_processing()
