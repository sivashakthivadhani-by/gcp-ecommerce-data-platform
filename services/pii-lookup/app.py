"""Audited contact-detail lookup for customer support.

Two layers of access control:
  1. Cloud Run IAM verifies the caller's Google identity token; only support may invoke.
  2. The service checks the caller against ALLOWED_CALLERS, so that even a project
     owner, who can invoke any service, gets no personal data.
Every request is audited before any data is returned. If the audit cannot be written,
no data is returned.
"""

from __future__ import annotations

import base64
import json
import os
import re
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, Header, HTTPException
from google.cloud import bigquery

from platformlib.jsonlog import get_logger

log = get_logger("pii-lookup")
app = FastAPI(title="PII lookup", version="1.0.0")

CUSTOMER_ID = re.compile(r"^CUST-\d{1,12}$")


def caller_email(authorization: str | None) -> str:
    """Email inside the ID token. Cloud Run has already verified the token's signature."""
    try:
        payload = (authorization or "").split(" ", 1)[1].split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        return claims["email"]
    except (IndexError, KeyError, ValueError) as exc:
        raise HTTPException(401, "an identity token with an email claim is required") from exc


def bigquery_client() -> bigquery.Client:
    return bigquery.Client(project=os.environ["GCP_PROJECT"], location=os.environ.get("GCP_REGION", "us-central1"))


def audit(client, caller: str, customer_id: str, outcome: str, request_id: str) -> None:
    row = {
        "request_id": request_id,
        "caller": caller,
        "customer_id": customer_id,
        "outcome": outcome,
        "requested_at": datetime.now(timezone.utc).isoformat(),
    }
    errors = client.insert_rows_json(f"{os.environ['GCP_PROJECT']}.ops.pii_audit", [row])
    if errors:
        log.error("audit write failed", extra={"fields": {"request_id": request_id}})
        raise HTTPException(503, "audit unavailable, no data returned")
    log.info("pii access", extra={"fields": row})


def find_contact(client, customer_id: str) -> dict | None:
    config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("id", "STRING", customer_id)])
    sql = f"SELECT name, email, phone, address FROM `{os.environ['GCP_PROJECT']}.pii_vault.customer` WHERE customer_id = @id"
    rows = list(client.query(sql, job_config=config).result())
    return dict(rows[0]) if rows else None


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/v1/customers/{customer_id}/contact")
def contact(customer_id: str, authorization: str | None = Header(None)) -> dict:
    caller = caller_email(authorization)
    request_id = uuid.uuid4().hex
    if not CUSTOMER_ID.match(customer_id):
        raise HTTPException(400, "customer id looks like CUST-123")
    client = bigquery_client()

    if caller not in os.environ["ALLOWED_CALLERS"].split(","):
        audit(client, caller, customer_id, "denied", request_id)
        raise HTTPException(403, "not a support identity")

    found = find_contact(client, customer_id)
    audit(client, caller, customer_id, "found" if found else "not_found", request_id)
    if not found:
        raise HTTPException(404, "unknown customer")
    return {"customer_id": customer_id, "request_id": request_id, **found}
