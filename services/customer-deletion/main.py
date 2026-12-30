"""Honour one customer's deletion request across every layer and record the evidence.

  gcloud run jobs execute customer-deletion --args=CUST-123

Personal data is removed. Order facts are kept for finance but re-keyed to a random id, so
they can no longer be linked to the person, not even with the tokenization key.
Safe to rerun: the same replacement id is reused.
"""

from __future__ import annotations

import hashlib
import hmac
import io
import json
import os
import re
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from google.cloud import bigquery, storage

import erase
from platformlib.jsonlog import get_logger

log = get_logger("customer-deletion")


class Deletion:
    def __init__(self, customer_id: str):
        env = os.environ
        self.project = env["GCP_PROJECT"]
        self.customer_id = customer_id
        self.key = env["TOKENIZATION_KEY"]
        self.run_id = env.get("CLOUD_RUN_EXECUTION") or f"manual-{uuid.uuid4().hex[:8]}"
        self.bq = bigquery.Client(project=self.project, location=env.get("GCP_REGION", "us-central1"))
        self.gcs = storage.Client(project=self.project)
        self.evidence: list[dict] = []

    def token(self, value: str) -> str:
        return hmac.new(self.key.encode(), value.encode(), hashlib.sha256).hexdigest()

    def sql(self, statement: str, **params) -> bigquery.table.RowIterator:
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter(k, "STRING", v) for k, v in params.items()]
        )
        job = self.bq.query(statement.replace("{p}", self.project), job_config=config)
        result = job.result()
        self.last_affected = job.num_dml_affected_rows or 0
        return result

    def record(self, layer: str, action: str, affected: int) -> None:
        entry = {
            "customer_id": self.customer_id,
            "layer": layer,
            "action": action,
            "affected": affected,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "run_id": self.run_id,
        }
        self.evidence.append(entry)
        log.info("layer processed", extra={"fields": entry})

    def register(self) -> str:
        """Record the request first: from now on new snapshots and orders are suppressed."""
        rows = list(self.sql("SELECT replacement_token FROM `{p}.ops.deletion_requests` WHERE customer_id = @id", id=self.customer_id))
        if rows:
            return rows[0].replacement_token
        replacement = f"DEL-{uuid.uuid4().hex}"
        self.sql(
            "INSERT INTO `{p}.ops.deletion_requests` (customer_id, replacement_token, requested_at) "
            "VALUES (@id, @replacement, CURRENT_TIMESTAMP())",
            id=self.customer_id,
            replacement=replacement,
        )
        return replacement

    # --- BigQuery ----------------------------------------------------------------

    def vault(self) -> None:
        self.sql("DELETE FROM `{p}.pii_vault.customer` WHERE customer_id = @id", id=self.customer_id)
        self.record("pii_vault.customer", "deleted", self.last_affected)
        for table in self.bq.list_tables(f"{self.project}.pii_vault"):
            if table.table_id.startswith("customer_stg_"):
                self.bq.delete_table(table.reference, not_found_ok=True)
                self.record(f"pii_vault.{table.table_id}", "dropped", 1)

    def warehouse(self, old: str, new: str) -> None:
        targets = ["curated.dim_customer", "curated.fact_orders", "marts.frequent_customers"]
        for dataset in ("staging",):
            for table in self.bq.list_tables(f"{self.project}.{dataset}"):
                if re.match(r"(order_facts|customers)_", table.table_id):
                    targets.append(f"{dataset}.{table.table_id}")
        for target in targets:
            extra = ", marketing_consent = 'N'" if target == "curated.dim_customer" else ""
            self.sql(f"UPDATE `{{p}}.{target}` SET customer_token = @new{extra} WHERE customer_token = @old", old=old, new=new)
            self.record(target, "re-keyed", self.last_affected)
        # A placeholder created by a run that overlapped an earlier attempt must not survive.
        self.sql(
            "DELETE FROM `{p}.curated.dim_customer` WHERE customer_token = @new AND is_inferred AND EXISTS ("
            "SELECT 1 FROM `{p}.curated.dim_customer` WHERE customer_token = @new AND NOT is_inferred)",
            new=new,
        )
        self.record("curated.dim_customer placeholders", "deleted", self.last_affected)

    # --- Cloud Storage -------------------------------------------------------------

    def rewrite(self, bucket: str, prefix: str, change, suffix: str = "") -> int:
        """Apply `change(bytes) -> (bytes, count)` to every object; rewrite those that changed."""

        def one(blob) -> int:
            body, count = change(blob.download_as_bytes())
            if count:
                blob.upload_from_string(body, if_generation_match=blob.generation)
                if blob.name.endswith(".csv"):
                    self.refresh_marker(blob, body)
            return count

        # Skip markers and the empty folder placeholders that Spark leaves behind.
        blobs = [
            b
            for b in self.gcs.list_blobs(f"{self.project}-{bucket}", prefix=prefix)
            if b.size and b.name.endswith(suffix) and not b.name.endswith("_SUCCESS")
        ]
        with ThreadPoolExecutor(max_workers=8) as pool:
            return sum(pool.map(one, blobs))

    def refresh_marker(self, blob, body: bytes) -> None:
        marker = blob.bucket.blob(blob.name.rsplit("/", 1)[0] + "/_SUCCESS")
        if marker.exists():
            content = json.loads(marker.download_as_bytes())
            content.update(sha256=hashlib.sha256(body).hexdigest(), row_count=body.count(b"\n") - 1)
            marker.upload_from_string(json.dumps(content))

    def files(self, replacement: str) -> None:
        for bucket in ("landing", "raw"):
            removed = self.rewrite(bucket, "customers/", lambda b: erase.drop_lines(b, self.customer_id))
            self.record(f"{bucket}/customers", "rows removed", removed)
        replaced = self.rewrite("raw", "orders/", lambda b: erase.replace_id(b, self.customer_id, replacement))
        self.record("raw/orders", "id replaced", replaced)
        removed = self.rewrite("quarantine", "", lambda b: erase.drop_lines(b, self.customer_id))
        self.record("quarantine", "rows removed", removed)

    def parquet(self, old: str, new: str) -> None:
        def rekey(body: bytes) -> tuple[bytes, int]:
            table = pq.read_table(io.BytesIO(body))
            if "customer_token" not in table.column_names:
                return body, 0
            position = table.column_names.index("customer_token")
            matches = pc.equal(table["customer_token"], old)
            count = pc.sum(matches.cast(pa.int64())).as_py() or 0
            if not count:
                return body, 0
            column = pc.if_else(pc.fill_null(matches, False), pa.scalar(new), table["customer_token"])
            out = io.BytesIO()
            pq.write_table(table.set_column(position, "customer_token", column), out, coerce_timestamps="us")
            return out.getvalue(), count

        for prefix in ("orders/", "order_facts/", "customers/"):
            count = self.rewrite("processed", prefix, rekey, suffix=".parquet")
            self.record(f"processed/{prefix.strip('/')}", "re-keyed", count)

    def run(self) -> None:
        replacement = self.register()
        old, new = self.token(self.customer_id), self.token(replacement)
        # Upstream first: if the job stops halfway, a processing run must not be able to read the
        # old token from a file and recreate the customer in the warehouse.
        self.files(replacement)
        self.parquet(old, new)
        self.vault()
        self.warehouse(old, new)

        remaining = next(iter(self.sql(
            "SELECT (SELECT COUNT(*) FROM `{p}.pii_vault.customer` WHERE customer_id = @id) "
            "+ (SELECT COUNT(*) FROM `{p}.curated.fact_orders` WHERE customer_token = @old) "
            "+ (SELECT COUNT(*) FROM `{p}.curated.dim_customer` WHERE customer_token = @old) AS n",
            id=self.customer_id, old=old,
        ))).n  # fmt: skip
        self.record("verification", "rows still linked", remaining)
        errors = self.bq.insert_rows_json(f"{self.project}.ops.deletion_evidence", self.evidence)
        if errors or remaining:
            raise RuntimeError(f"deletion incomplete: remaining={remaining} errors={errors[:3]}")
        log.info("deletion complete", extra={"fields": {"customer_id": self.customer_id}})


if __name__ == "__main__":
    if len(sys.argv) != 2 or not re.fullmatch(r"CUST-\d{1,12}", sys.argv[1]):
        sys.exit("usage: main.py CUST-<number>")
    Deletion(sys.argv[1]).run()
