"""Operational DAGs: the 06:00 finance check, freshness monitoring and replay from raw."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

from platform_common import DEFAULT_ARGS, PROCESSED, PROJECT, REGION, emit_event


def client():
    return BigQueryHook(location=REGION).get_client(project_id=PROJECT)


@task
def check_finance_cutoff() -> None:
    """Records what finance can see at 06:00 and warns if yesterday is not final."""
    day = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    rows = list(
        client()
        .query(f"SELECT status, provisional_reason FROM `{PROJECT}.ops.partition_status` WHERE dataset='orders' AND partition_date='{day}'")
        .result()
    )
    status = rows[0].status if rows else "MISSING"
    reason = rows[0].provisional_reason if rows else "no data published"
    emit_event("finance_cutoff", "INFO" if status == "FINAL" else "WARNING", date=str(day), status=status, reason=reason)


@task
def check_freshness() -> None:
    """The operations promise is data at most 60 minutes behind the source."""
    row = next(iter(client().query(
        f"SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(updated_at), MINUTE) AS age FROM `{PROJECT}.curated.fact_orders`"
    ).result()))  # fmt: skip
    age = row.age if row.age is not None else 999999
    emit_event("freshness", "ERROR" if age > 60 else "INFO", dataset="orders", age_minutes=age, breach=age > 60)


@task
def reset_for_replay() -> None:
    """Forget that inputs of a date range were processed; the process DAG then rebuilds them from raw.

    Order windows are dated by *change* time and an order can change for 30 days,
    so windows up to 30 days after the range are replayed as well.
    """
    params = get_current_context()["params"]
    start, end = date.fromisoformat(params["from_date"]), date.fromisoformat(params["to_date"])
    until = end + timedelta(days=30)
    bq = client()
    # First make the inputs pending again. If anything below fails, the next process run
    # rebuilds the data by itself, and rerunning this task is safe.
    bq.query(
        f"""
        DELETE FROM `{PROJECT}.ops.file_log`
        WHERE (source = 'orders' AND SUBSTR(file, 15, 8) BETWEEN '{start:%Y%m%d}' AND '{until:%Y%m%d}')
           OR (source IN ('order_items', 'fx_rates') AND business_date BETWEEN '{start}' AND '{end}')
        """
    ).result()
    if params["rebuild"]:
        gcs = GCSHook()
        day = start
        while day <= end:
            for table in ("orders", "order_items", "order_facts"):
                for name in gcs.list(PROCESSED, prefix=f"{table}/order_date={day}/") or []:
                    gcs.delete(PROCESSED, name)
            day += timedelta(days=1)
        for table in ("fact_orders", "fact_order_lines", "reconciliation"):
            bq.query(f"DELETE FROM `{PROJECT}.curated.{table}` WHERE order_date BETWEEN '{start}' AND '{end}'").result()
    emit_event("replay_requested", from_date=str(start), to_date=str(end), rebuild=params["rebuild"])


with DAG(
    dag_id="finance_cutoff",
    schedule=CronTriggerTimetable("0 6 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 30),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["operations"],
):
    check_finance_cutoff()

with DAG(
    dag_id="freshness_monitor",
    schedule=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 30),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["operations"],
):
    check_freshness()

# airflow dags trigger replay --conf '{"from_date": "2026-12-01", "to_date": "2026-12-03"}'
with DAG(
    dag_id="replay",
    schedule=None,
    start_date=datetime(2026, 12, 30),
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "from_date": Param("2026-12-01", type="string", format="date"),
        "to_date": Param("2026-12-01", type="string", format="date"),
        "rebuild": Param(False, type="boolean", description="Delete the range first instead of merging over it"),
    },
    tags=["operations"],
):
    reset_for_replay() >> TriggerDagRunOperator(task_id="process", trigger_dag_id="process")
