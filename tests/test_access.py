"""Audit-before-answer in pii-lookup, and the file rewriting behind deletion requests."""

import base64
import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "services" / "common")]


def load(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


erase = load("erase", "services/customer-deletion/erase.py")


def test_drop_lines_matches_whole_ids_only():
    body = b"customer_id,name\nCUST-1,A\nCUST-12,B\n\"CUST-1,broken\n"
    result, removed = erase.drop_lines(body, "CUST-1")
    assert (result, removed) == (b"customer_id,name\nCUST-12,B\n", 2)


def test_replace_id_in_raw_json():
    body = b'{"data":[{"customer_id":"CUST-1"},{"customer_id":"CUST-10"}]}'
    result, count = erase.replace_id(body, "CUST-1", "DEL-x")
    assert count == 1
    assert [r["customer_id"] for r in json.loads(result)["data"]] == ["DEL-x", "CUST-10"]


def bearer(email: str) -> dict:
    claims = base64.urlsafe_b64encode(json.dumps({"email": email}).encode()).decode().rstrip("=")
    return {"Authorization": f"Bearer h.{claims}.SIGNATURE_REMOVED_BY_GOOGLE"}


class FakeBigQuery:
    def __init__(self, audit_fails=False):
        self.audit, self.audit_fails = [], audit_fails

    def insert_rows_json(self, table, rows):
        if self.audit_fails:
            return [{"error": "down"}]
        self.audit += rows
        return []


@pytest.fixture
def lookup(monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    from fastapi.testclient import TestClient

    module = load("pii_app", "services/pii-lookup/app.py")
    monkeypatch.setenv("GCP_PROJECT", "p")
    monkeypatch.setenv("ALLOWED_CALLERS", "support@example.com")
    fake = FakeBigQuery()
    monkeypatch.setattr(module, "bigquery_client", lambda: fake)
    monkeypatch.setattr(module, "find_contact", lambda client, cid: {"name": "A", "email": "a@example.com"} if cid == "CUST-1" else None)
    return TestClient(module.app), fake


def test_support_gets_contact_and_it_is_audited(lookup):
    client, fake = lookup
    response = client.get("/v1/customers/CUST-1/contact", headers=bearer("support@example.com"))
    assert response.status_code == 200 and response.json()["email"] == "a@example.com"
    assert [(r["caller"], r["customer_id"], r["outcome"]) for r in fake.audit] == [("support@example.com", "CUST-1", "found")]


def test_anyone_else_is_denied_and_audited(lookup):
    client, fake = lookup
    response = client.get("/v1/customers/CUST-1/contact", headers=bearer("analyst@example.com"))
    assert response.status_code == 403 and "email" not in response.text
    assert fake.audit[0]["outcome"] == "denied"


def test_no_audit_means_no_data(lookup):
    client, fake = lookup
    fake.audit_fails = True
    response = client.get("/v1/customers/CUST-1/contact", headers=bearer("support@example.com"))
    assert response.status_code == 503 and "a@example.com" not in response.text
