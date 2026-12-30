"""Configuration, events and alerting shared by all DAGs. Values come from the environment."""

from __future__ import annotations

import hashlib
import os
import re
from datetime import timedelta

PROJECT = os.environ.get("GCP_PROJECT", "local-project")
REGION = os.environ.get("GCP_REGION", "us-central1")
LANDING = f"{PROJECT}-landing"
RAW = f"{PROJECT}-raw"
PROCESSED = f"{PROJECT}-processed"
QUARANTINE = f"{PROJECT}-quarantine"
SYSTEM = f"{PROJECT}-system"
SPARK_SA = f"sa-spark@{PROJECT}.iam.gserviceaccount.com"
SUBNET = f"data-platform-{REGION}"


def safe_id(run_id: str, prefix: str = "") -> str:
    """Short id for Dataproc batches and BigQuery table names: <prefix><timestamp>-<hash>."""
    stamp = re.sub(r"\D", "", run_id)[:14]
    return f"{prefix}{stamp}-{hashlib.sha256(run_id.encode()).hexdigest()[:6]}"


def emit_event(event: str, severity: str = "INFO", **fields) -> None:
    """Structured event in Cloud Logging. Dashboards and alert policies are built on these."""
    from google.cloud import logging as cloud_logging

    client = cloud_logging.Client(project=PROJECT)
    client.logger("pipeline-events").log_struct({"event": event, **fields}, severity=severity)


def alert_on_failure(context) -> None:
    """Carries everything needed to act: DAG, task, date, error and log link."""
    task = context["task_instance"]
    emit_event(
        "task_failed",
        "ERROR",
        dag=task.dag_id,
        task=task.task_id,
        run_id=context["run_id"],
        date=str(context.get("logical_date") or context["dag_run"].run_after),
        error=str(context.get("exception"))[:1000],
        log_url=task.log_url,
    )


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": alert_on_failure,
}
