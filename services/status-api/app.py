"""Data product status, answered entirely from the pipeline's own metadata.

Access is controlled by Cloud Run IAM: only granted identities reach this code.
"""

from __future__ import annotations

import os
from datetime import date

from fastapi import FastAPI, HTTPException
from google.cloud import bigquery

from platformlib.jsonlog import get_logger

log = get_logger("status-api")
app = FastAPI(title="Data product status API", version="1.0.0")

# Every mart is built from the orders partitions, so it shares their status.
DATASETS = {"orders", "daily_region_sales", "daily_revenue_growth", "order_status_by_region"}


def query(sql: str, **params) -> list[dict]:
    project = os.environ["GCP_PROJECT"]
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(name, "DATE" if isinstance(value, date) else "STRING", value)
            for name, value in params.items()
        ]
    )
    client = bigquery.Client(project=project, location=os.environ.get("GCP_REGION", "us-central1"))
    return [dict(row) for row in client.query(sql.format(project=project), job_config=config).result()]


def require(name: str) -> None:
    if name not in DATASETS:
        raise HTTPException(404, f"unknown dataset; known: {', '.join(sorted(DATASETS))}")


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/v1/datasets/{name}/partitions/{partition_date}")
def partition(name: str, partition_date: date) -> dict:
    require(name)
    rows = query(
        "SELECT status, provisional_reason, revision, row_count, dq_result, may_restate_until, last_refreshed_at, run_id "
        "FROM `{project}.ops.partition_status` WHERE dataset = 'orders' AND partition_date = @day",
        day=partition_date,
    )
    if not rows:
        raise HTTPException(404, "no data has been published for this date")
    row = rows[0]
    checks = query(
        "SELECT check_name, severity, observed, threshold, passed FROM `{project}.ops.dq_results` "
        "WHERE run_id = @run ORDER BY check_name",
        run=row["run_id"],
    )
    log.info("partition status served", extra={"fields": {"dataset": name, "date": str(partition_date)}})
    return {
        "dataset": name,
        "partition_date": partition_date,
        "status": row["status"],
        "provisional_reason": row["provisional_reason"],
        "revision": row["revision"],
        "may_restate_until": row["may_restate_until"],
        "last_refreshed_at": row["last_refreshed_at"],
        "row_count": row["row_count"],
        "data_quality": {"result": row["dq_result"], "checks": checks},
        "pipeline_run_id": row["run_id"],
    }


@app.get("/v1/datasets/{name}/freshness")
def freshness(name: str) -> dict:
    require(name)
    row = query(
        "SELECT MAX(updated_at) AS latest_source_change, "
        "TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(updated_at), MINUTE) AS age_minutes "
        "FROM `{project}.curated.fact_orders`"
    )[0]
    run = query(
        "SELECT run_id, finished_at FROM `{project}.ops.pipeline_runs` WHERE status = 'SUCCESS' "
        "ORDER BY finished_at DESC LIMIT 1"
    )
    return {
        "dataset": name,
        **row,
        "slo_minutes": 60,
        "within_slo": row["age_minutes"] is not None and row["age_minutes"] <= 60,
        "last_successful_run": run[0] if run else None,
    }
