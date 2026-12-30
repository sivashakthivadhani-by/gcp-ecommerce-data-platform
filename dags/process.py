"""Processing, triggered by data readiness rather than by the clock.

plan -> ensure tables -> Spark -> quality gate -> merge -> marts -> partition status

What to process is derived from state: everything published in raw that ops.file_log
does not record as processed. A failed run therefore leaves its inputs pending, and the
next run picks them up. One run at a time, so two runs can never write the same data.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowSkipException
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import DAG, Asset, task

from platform_common import (
    DEFAULT_ARGS,
    PROCESSED,
    PROJECT,
    QUARANTINE,
    RAW,
    REGION,
    SPARK_SA,
    SUBNET,
    SYSTEM,
    emit_event,
    safe_id,
)

# Caps keep one run bounded; the rest is picked up by the next run.
MAX_WINDOWS, MAX_ITEM_DATES, MAX_FX_DATES = 200, 70, 100
FILE_PATTERN = re.compile(r"^(\w+)/dt=([\d-]+)/rev=(\d+)/_SUCCESS$")


def query_rows(sql: str) -> list:
    return list(BigQueryHook(location=REGION).get_client(project_id=PROJECT).query(sql).result())


@task
def plan(airflow_run_id: str) -> dict:
    """Find unprocessed inputs and build the parameters for this run."""
    gcs = GCSHook()
    done = {r.file for r in query_rows(f"SELECT DISTINCT file FROM `{PROJECT}.ops.file_log`")}

    windows = sorted(
        name.split("/")[1]
        for name in gcs.list(RAW, match_glob="orders/*/_SUCCESS") or []
        if name.removesuffix("/_SUCCESS") not in done
    )[:MAX_WINDOWS]

    pending: dict[str, list[tuple[str, str]]] = {}
    for name in gcs.list(RAW, match_glob="*/dt=*/rev=*/_SUCCESS") or []:
        match = FILE_PATTERN.match(name)
        folder = name.removesuffix("/_SUCCESS")
        if match and folder not in done:
            pending.setdefault(match[1], []).append((match[2], folder))
    for files in pending.values():
        files.sort()

    # Snapshots are applied one date per run, oldest first, so that history builds in order.
    customers = pending.get("customers", [])[:1]
    products = pending.get("products", [])[:1]
    items = pending.get("order_items", [])
    item_dates = sorted({day for day, _ in items})[:MAX_ITEM_DATES]
    fx = pending.get("fx_rates", [])
    fx_dates = sorted({day for day, _ in fx})[:MAX_FX_DATES]

    run = safe_id(airflow_run_id, "p-")
    now = datetime.now(timezone.utc)
    inputs = [("orders", None, f"orders/{w}") for w in windows]
    inputs += [("customers", day, folder) for day, folder in customers]
    inputs += [("products", day, folder) for day, folder in products]
    inputs += [("order_items", day, folder) for day, folder in items if day in item_dates]
    inputs += [("fx_rates", day, folder) for day, folder in fx if day in fx_dates]

    args = ["--run-id", run, "--project", PROJECT, "--raw-bucket", RAW, "--processed-bucket", PROCESSED,
            "--quarantine-bucket", QUARANTINE, "--system-bucket", SYSTEM,
            "--token-secret", f"projects/{PROJECT}/secrets/tokenization-key/versions/latest"]  # fmt: skip
    if windows:
        args += ["--orders-windows", ",".join(windows)]
    if item_dates:
        args += ["--item-dates", ",".join(item_dates)]
    if fx_dates:
        args += ["--fx-dates", ",".join(fx_dates)]
    if customers:
        args += ["--customers-date", customers[0][0]]
    if products:
        args += ["--products-date", products[0][0]]

    emit_event("run_planned", run_id=run, windows=len(windows), item_dates=len(item_dates), fx_dates=len(fx_dates))
    return {
        "run_id": run,
        "args": args,
        "inputs": inputs,
        "params": {"project": PROJECT, "suffix": run.replace("-", "_"), "run_id": run, "run_date": now.date().isoformat()},
    }


@task.short_circuit
def has_work(plan_result: dict) -> bool:
    """Skips the whole run when there is nothing new, whatever the downstream trigger rules."""
    return bool(plan_result["inputs"])


@task(retries=0)
def read_summary(plan_result: dict) -> dict:
    summary = json.loads(GCSHook().download(SYSTEM, f"runs/{plan_result['run_id']}.json"))
    bad = sum(s["bad"] for s in summary["sources"].values())
    good = sum(s["good"] for s in summary["sources"].values())
    emit_event("rows_processed", run_id=plan_result["run_id"], good=good, quarantined=bad, sources=summary["sources"])
    return summary


@task(trigger_rule="one_failed", retries=0)
def reject_bad_inputs(plan_result: dict) -> None:
    """If Spark refused to publish for quality reasons, park those files so later runs are not blocked."""
    if not plan_result:
        return  # planning itself failed, so there is nothing to reject
    gcs = GCSHook()
    name = f"runs/{plan_result['run_id']}.json"
    if not gcs.exists(SYSTEM, name):
        return  # not a quality failure: keep the inputs pending and retry them
    summary = json.loads(gcs.download(SYSTEM, name))
    if summary.get("status") != "FAILED_QUALITY":
        return
    over = {s for s, c in summary["sources"].items() if c["bad_fraction"] > 0.01}
    rows = [
        {"source": f"rejected:{source}", "business_date": day, "file": folder, "run_id": plan_result["run_id"],
         "processed_at": datetime.now(timezone.utc).isoformat()}
        for source, day, folder in plan_result["inputs"] if source in over
    ]  # fmt: skip
    if rows:
        BigQueryHook(location=REGION).get_client(project_id=PROJECT).insert_rows_json(f"{PROJECT}.ops.file_log", rows)
    emit_event("quality_failure", "ERROR", run_id=plan_result["run_id"], sources=sorted(over), files=[r["file"] for r in rows])


class SqlFile(BigQueryInsertJobOperator):
    """Run a versioned SQL file with this run's parameters; skip if its staging table was not loaded."""

    def __init__(self, sql_file: str, needs: str | None = None, **kwargs):
        self.needs = needs
        super().__init__(
            location=REGION,
            project_id=PROJECT,
            configuration={
                "query": {
                    "query": "{% set params = ti.xcom_pull(task_ids='plan')['params'] %}{% include '" + sql_file + "' %}",
                    "useLegacySql": False,
                },
                "labels": {"pipeline": "process", "run_id": "{{ ti.xcom_pull(task_ids='plan')['run_id'] }}"},
            },
            **kwargs,
        )

    def execute(self, context):
        if self.needs:
            summary = context["ti"].xcom_pull(task_ids="read_summary")
            if self.needs not in summary["loaded"]:
                raise AirflowSkipException(f"no {self.needs} data in this run")
        return super().execute(context)


@task(trigger_rule="none_failed")
def record_processed(plan_result: dict) -> None:
    now = datetime.now(timezone.utc).isoformat()
    rows = [
        {"source": source, "business_date": day, "file": folder, "run_id": plan_result["run_id"], "processed_at": now}
        for source, day, folder in plan_result["inputs"]
    ]
    client = BigQueryHook(location=REGION).get_client(project_id=PROJECT)
    for start in range(0, len(rows), 500):
        errors = client.insert_rows_json(f"{PROJECT}.ops.file_log", rows[start : start + 500])
        if errors:
            raise RuntimeError(f"could not record processed inputs: {errors[:3]}")


@task(trigger_rule="none_failed")
def report(plan_result: dict) -> None:
    result = query_rows(
        f"SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(updated_at), MINUTE) AS age FROM `{PROJECT}.curated.fact_orders`"
    )
    emit_event("freshness", dataset="orders", age_minutes=result[0].age)
    client = BigQueryHook(location=REGION).get_client(project_id=PROJECT)
    client.insert_rows_json(
        f"{PROJECT}.ops.pipeline_runs",
        [{"run_id": plan_result["run_id"], "pipeline": "process", "status": "SUCCESS",
          "details": json.dumps({"inputs": len(plan_result["inputs"])}),
          "finished_at": datetime.now(timezone.utc).isoformat()}],
    )  # fmt: skip
    emit_event("run_succeeded", run_id=plan_result["run_id"])


with DAG(
    dag_id="process",
    schedule=(Asset("orders_raw") | Asset("files_raw")),
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,  # the marts run in parallel, but not all at once on a small VM
    default_args=DEFAULT_ARGS,
    template_searchpath=["/opt/airflow/synced/sql"],
    tags=["processing"],
) as dag:
    planned = plan("{{ run_id }}")

    ensure_tables = BigQueryInsertJobOperator(
        task_id="ensure_tables",
        location=REGION,
        project_id=PROJECT,
        configuration={
            "query": {
                "query": "{% set params = ti.xcom_pull(task_ids='plan')['params'] %}{% include 'ddl/curated.sql' %}",
                "useLegacySql": False,
            }
        },
    )

    spark = DataprocCreateBatchOperator(
        task_id="spark",
        project_id=PROJECT,
        region=REGION,
        batch_id="{{ ti.xcom_pull(task_ids='plan')['run_id'] }}-{{ ti.try_number }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{SYSTEM}/spark/job.py",
                "python_file_uris": [f"gs://{SYSTEM}/spark/{n}.py" for n in ("transforms", "contracts")],
                "file_uris": [f"gs://{SYSTEM}/contracts/{n}.yaml" for n in ("orders", "order_items", "customers", "products", "fx_rates")],
                "args": planned["args"],  # a task output stays a list; a Jinja string would not
            },
            "runtime_config": {
                "version": "2.2",
                "properties": {
                    # 12 vCPUs in total: the smallest serverless shape.
                    "spark.driver.cores": "4",
                    "spark.executor.cores": "4",
                    "spark.executor.instances": "2",
                    "spark.dynamicAllocation.enabled": "false",
                    "spark.dataproc.lineage.enabled": "true",
                },
            },
            "environment_config": {"execution_config": {"service_account": SPARK_SA, "subnetwork_uri": SUBNET}},
        },
        retries=1,
    )

    summary = read_summary(planned)
    rejected = reject_bad_inputs(planned)

    gate = SqlFile(task_id="quality_gate", sql_file="dq/orders.sql", needs="order_facts", retries=0)
    load_fx = SqlFile(task_id="load_fx", sql_file="load/fx_rates.sql", needs="fx_rates", trigger_rule="none_failed")
    load_customers = SqlFile(task_id="load_customers", sql_file="load/customers.sql", needs="customers", trigger_rule="none_failed")
    load_products = SqlFile(task_id="load_products", sql_file="load/products.sql", needs="products", trigger_rule="none_failed")
    load_orders = SqlFile(task_id="load_orders", sql_file="load/orders.sql", needs="order_facts", trigger_rule="none_failed")
    load_lines = SqlFile(task_id="load_order_lines", sql_file="load/order_lines.sql", needs="order_lines", trigger_rule="none_failed")

    recorded = record_processed(planned)
    status = SqlFile(task_id="partition_status", sql_file="ops/partition_status.sql", needs="order_facts", trigger_rule="none_failed")
    marts = [
        SqlFile(task_id=f"mart_{name}", sql_file=f"marts/{name}.sql", trigger_rule="none_failed")
        for name in (
            "01_daily_region_sales", "02_frequent_customers", "03_daily_revenue_growth", "04_top_products_monthly",
            "05_reconciliation_exceptions", "06_monthly_region_revenue", "07_repeat_purchase_rate",
            "08_marketing_audience", "09_order_status_by_region",
        )  # fmt: skip
    ]
    finished = report(planned)

    has_work(planned) >> ensure_tables >> spark >> summary >> gate >> load_fx >> load_customers >> load_products >> load_orders >> load_lines
    load_lines >> recorded >> status >> finished
    recorded >> marts >> finished
    spark >> rejected
