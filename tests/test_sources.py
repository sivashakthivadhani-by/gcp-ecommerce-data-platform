"""The two source systems must be reproducible and must agree with each other."""

import csv
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "services" / p) for p in ("common", "orders-api", "file-generator")]

from fastapi.testclient import TestClient  # noqa: E402

import main as file_generator  # noqa: E402
from shopsim import generator as gen  # noqa: E402

SMALL = gen.SimConfig(
    start=date(2026, 11, 1), days=10, orders_per_day=1000, base_customers=2000, base_products=200
)
WINDOW = {"updated_after": "2026-11-02T00:00:00Z", "updated_before": "2026-11-04T00:00:00Z"}
AUTH = {"Authorization": "Bearer test-token"}
ADMIN = {"Authorization": "Bearer admin-token"}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("ORDERS_API_TOKEN", "test-token")
    monkeypatch.setenv("ORDERS_API_ADMIN_TOKEN", "admin-token")
    monkeypatch.delenv("SOURCE_STATE_BUCKET", raising=False)
    monkeypatch.setattr(gen.SimConfig, "from_env", classmethod(lambda cls: SMALL))
    monkeypatch.setenv("CHAOS_ENABLED", "false")
    monkeypatch.setenv("CHAOS_HARD_LIMIT_RPS", "1000")
    import app

    with TestClient(app.app) as test_client:
        yield test_client


def read_all(client, page_size=200, **window):
    records, token = [], None
    while True:
        params = {**(window or WINDOW), "page_size": page_size}
        if token:
            params["page_token"] = token
        response = client.get("/v1/orders", params=params, headers=AUTH)
        assert response.status_code == 200, response.text
        records += response.json()["data"]
        token = response.json()["next_page_token"]
        if not token:
            return records


def test_pagination_returns_every_record_once(client):
    records = read_all(client)
    assert len(records) > 200
    assert len({r["order_id"] for r in records}) == len(records)
    assert records == read_all(client, page_size=999)


def test_invalid_token_is_rejected(client):
    assert client.get("/v1/orders", params=WINDOW, headers={"Authorization": "Bearer no"}).status_code == 401


def test_chaos_returns_retry_after(client):
    client.put("/admin/chaos", json={"rate_429": 1, "hard_limit_rps": 1000}, headers=ADMIN)
    response = client.get("/v1/orders", params=WINDOW, headers=AUTH)
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "2"


def test_hard_limit(client):
    client.put("/admin/chaos", json={"enabled": False, "hard_limit_rps": 2}, headers=ADMIN)
    codes = [client.get("/v1/orders", params=WINDOW, headers=AUTH).status_code for _ in range(4)]
    assert codes == [200, 200, 429, 429]


def test_duplicates_repeat_the_previous_record(client):
    client.put(
        "/admin/chaos",
        json={"rate_429": 0, "rate_5xx": 0, "rate_slow": 0, "rate_duplicate": 1, "hard_limit_rps": 1000},
        headers=ADMIN,
    )
    records = read_all(client)
    assert len(records) > len({r["order_id"] for r in records})


def test_status_change_appears_in_a_current_window(client):
    order = read_all(client)[0]["order_id"]
    assert client.post(f"/admin/orders/{order}/status", json={"order_status": "refunded"}, headers=ADMIN).is_success
    now = datetime.now(timezone.utc)
    changed = read_all(
        client,
        updated_after=now.strftime("%Y-%m-%dT00:00:00Z"),
        updated_before="2100-01-01T00:00:00Z",
    )
    assert [r["order_status"] for r in changed if r["order_id"] == order] == ["refunded"]


def test_item_totals_match_order_totals():
    orders = gen.orders_for_day(SMALL, 2)
    totals = [0.0] * SMALL.orders_per_day
    for position, quantity, price in zip(orders.item_order, orders.quantity, orders.unit_price):
        totals[position] += quantity * price
    wrong = sum(abs(a - b) > 0.01 for a, b in zip(totals, orders.total))
    assert wrong <= SMALL.orders_per_day * 0.01  # only the deliberately injected mismatches


def test_file_has_marker_with_row_count_and_malformed_rows(tmp_path):
    settings = file_generator.Settings(malformed_rate=0.05)
    file_generator.write(SMALL, settings, file_generator.Landing(str(tmp_path)), "order_items", 2)
    folder = tmp_path / "order_items" / "dt=2026-11-03" / "rev=000"
    lines = (folder / "order_items.csv").read_text().splitlines()
    marker = json.loads((folder / "_SUCCESS").read_text())
    assert marker["row_count"] == len(lines) - 1
    bad = [line for line in lines[1:] if "not-a-number" in line or line.startswith('"') or len(line.split(",")) != 6]
    assert 0.04 < len(bad) / marker["row_count"] < 0.06


def test_schema_drift(tmp_path):
    settings = file_generator.Settings(drift_loyalty_tier=True, drift_price_rename=True, malformed_rate=0)
    landing = file_generator.Landing(str(tmp_path))
    for source in ("customers", "order_items"):
        file_generator.write(SMALL, settings, landing, source, 2)

    def header(source):
        with open(tmp_path / source / "dt=2026-11-03" / "rev=000" / f"{source}.csv") as handle:
            return next(csv.reader(handle))

    assert header("customers")[-1] == "loyalty_tier"
    assert "price" in header("order_items") and "unit_price" not in header("order_items")
