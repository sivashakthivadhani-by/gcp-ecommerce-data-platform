"""File ingestion: contract check, checksum check, then copy landing -> raw.

Three schedules:
  ingest_daily_files     waits (without holding a worker) for today's files, with cut-offs
  ingest_weekly_products the same, for the Sunday catalog
  ingest_new_files       every 15 minutes, picks up anything else: late files and corrected resends

Late items policy: at 06:00 UTC whatever has arrived is already published and the date is
PROVISIONAL. The sensor keeps waiting until 12:00, and the date becomes FINAL on the
processing run that follows the file's arrival.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta

from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.sdk import DAG, Asset, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

from contracts import BreakingSchemaChange, load_contract
from platform_common import DEFAULT_ARGS, LANDING, RAW, emit_event

FILES_RAW = Asset("files_raw")
CONTRACTS = "/opt/airflow/synced/contracts"


def ingest_folder(folder: str) -> str | None:
    """Validate and copy one landing folder `<source>/dt=<date>/rev=<n>`."""
    gcs = GCSHook()
    if gcs.exists(RAW, f"{folder}/_SUCCESS"):
        return None  # already ingested
    marker_bytes = gcs.download(LANDING, f"{folder}/_SUCCESS")
    marker = json.loads(marker_bytes)
    source = folder.split("/")[0]
    body = gcs.download(LANDING, marker["file"])

    if hashlib.sha256(body).hexdigest() != marker["sha256"]:
        raise ValueError(f"checksum mismatch for {marker['file']}")

    if source != "fx_rates":
        header = body.split(b"\n", 1)[0].decode().split(",")
        try:
            added = load_contract(CONTRACTS, source).check_header(header)
        except BreakingSchemaChange as exc:
            # Blocked before processing. The marker stops the same file from alerting again.
            gcs.upload(LANDING, f"{folder}/_REJECTED", data=str(exc))
            emit_event("schema_breaking_change", "ERROR", source=source, file=marker["file"], error=str(exc))
            raise
        if added:
            emit_event("schema_additive_change", "WARNING", source=source, columns=added)

    gcs.copy(LANDING, marker["file"], RAW, marker["file"])
    gcs.copy(LANDING, f"{folder}/_SUCCESS", RAW, f"{folder}/_SUCCESS")
    emit_event("file_ingested", source=source, file=marker["file"], rows=marker["row_count"])
    return folder


@task(retries=1, outlets=[FILES_RAW])
def ingest(source: str, date_template: str) -> str | None:
    day = get_current_context()["task"].render_template(date_template, get_current_context())
    return ingest_folder(f"{source}/dt={day}/rev=000")


def wait_for(source: str, day: str, cutoff: timedelta, optional: bool = False):
    return GCSObjectExistenceSensor(
        task_id=f"wait_for_{source}",
        bucket=LANDING,
        object=f"{source}/dt={day}/rev=000/_SUCCESS",
        mode="reschedule",  # frees the worker between checks
        poke_interval=300,
        timeout=cutoff.total_seconds(),
        soft_fail=optional,
        execution_timeout=None,
        retries=0,
    )


# The trigger time is 00:10; items are for the previous day, snapshots for the current one.
TODAY = "{{ logical_date | ds }}"
YESTERDAY = "{{ (logical_date - macros.timedelta(days=1)) | ds }}"

with DAG(
    dag_id="ingest_daily_files",
    schedule=CronTriggerTimetable("10 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 31),
    catchup=False,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "files", "daily"],
):
    # Items are due 02:00 and may be 6 hours late; alert if still missing at 12:00.
    wait_for("order_items", YESTERDAY, timedelta(hours=12)) >> ingest.override(task_id="ingest_order_items")("order_items", YESTERDAY)
    wait_for("customers", TODAY, timedelta(hours=6)) >> ingest.override(task_id="ingest_customers")("customers", TODAY)
    # A missing FX file is expected now and then: the sensor is skipped and the date stays provisional.
    wait_for("fx_rates", TODAY, timedelta(hours=6), optional=True) >> ingest.override(task_id="ingest_fx_rates")("fx_rates", TODAY)

with DAG(
    dag_id="ingest_weekly_products",
    schedule=CronTriggerTimetable("15 0 * * 0", timezone="UTC"),
    start_date=datetime(2026, 12, 31),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "files", "weekly"],
):
    wait_for("products", TODAY, timedelta(hours=12)) >> ingest.override(task_id="ingest_products")("products", TODAY)


@task
def discover() -> list[str]:
    """Landing folders that are published but neither ingested nor rejected."""
    gcs = GCSHook()
    landing = set(gcs.list(LANDING) or [])
    raw = set(gcs.list(RAW, match_glob="*/dt=*/rev=*/_SUCCESS") or [])
    return sorted(
        folder
        for folder in (name.removesuffix("/_SUCCESS") for name in landing if name.endswith("/_SUCCESS"))
        if f"{folder}/_SUCCESS" not in raw and f"{folder}/_REJECTED" not in landing
    )[:200]


@task(retries=1, outlets=[FILES_RAW], max_active_tis_per_dag=4)
def ingest_one(folder: str) -> str | None:
    return ingest_folder(folder)


with DAG(
    dag_id="ingest_new_files",
    schedule=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 30),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "files"],
):
    ingest_one.expand(folder=discover())
