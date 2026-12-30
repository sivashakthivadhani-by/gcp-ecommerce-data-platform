"""Transformation logic, on a local Spark session."""

import os
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / p) for p in ("spark", "services/common", "services/file-generator")]

from pyspark.sql import SparkSession  # noqa: E402

import transforms as tx  # noqa: E402
from contracts import BreakingSchemaChange, load_contract  # noqa: E402

CONTRACTS = ROOT / "contracts"


@pytest.fixture(scope="session")
def spark():
    # Worker processes must be able to import our modules, as --py-files does on Dataproc.
    os.environ["PYTHONPATH"] = os.pathsep.join([str(ROOT / "spark"), os.environ.get("PYTHONPATH", "")])
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def read_csv(spark, path):
    header = path.read_text().splitlines()[0].split(",")
    return (
        spark.read.schema(tx.csv_schema(header))
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", tx.CORRUPT)
        .csv(str(path))
    )


@pytest.mark.parametrize("source", ["order_items", "customers", "products"])
def test_every_injected_bad_row_is_caught(spark, tmp_path, source):
    import main as file_generator
    from shopsim import generator as gen

    cfg = gen.SimConfig(start=date(2026, 11, 1), days=5, orders_per_day=1000, base_customers=2000, base_products=1000)
    settings = file_generator.Settings(malformed_rate=0.05)
    file_generator.write(cfg, settings, file_generator.Landing(str(tmp_path)), source, 2)
    path = tmp_path / source / "dt=2026-11-03" / "rev=000" / f"{source}.csv"

    good, bad = tx.validate(read_csv(spark, path).cache(), load_contract(CONTRACTS, source))
    injected = round((len(path.read_text().splitlines()) - 1) * 0.05)
    assert bad.count() >= injected * 0.95
    assert bad.count() <= injected * 1.1
    assert good.count() > 0
    assert bad.where("reason is null").count() == 0


def test_validation_gives_reason_codes(spark):
    rows = [
        ("ORD-1", "I1", "P1", "2", "5.00", "2026-12-01 10:00:00"),
        ("ORD-2", "I1", "P1", "x", "5.00", "2026-12-01 10:00:00"),
        ("ORD-3", "I1", "P1", "0", "5.00", "2026-12-01 10:00:00"),
        ("", "I1", "P1", "1", "5.00", "2026-12-01 10:00:00"),
        ("ORD-5", "I1", "P1", "1", "5.00", "yesterday"),
    ]
    frame = spark.createDataFrame(rows, "order_id string, item_id string, product_id string, quantity string, unit_price string, updated_at string")
    good, bad = tx.validate(frame, load_contract(CONTRACTS, "order_items"))
    assert [r.order_id for r in good.collect()] == ["ORD-1"]
    assert sorted(r.reason for r in bad.collect()) == ["INVALID_quantity", "INVALID_updated_at", "MISSING_order_id", "OUT_OF_RANGE_quantity"]


def test_dedupe_keeps_latest_and_is_deterministic(spark):
    rows = [("A", "old", datetime(2026, 12, 1)), ("A", "new", datetime(2026, 12, 2)), ("B", "x", datetime(2026, 12, 1)), ("B", "y", datetime(2026, 12, 1))]
    frame = spark.createDataFrame(rows, "order_id string, value string, updated_at timestamp")
    first = {r.order_id: r.value for r in tx.dedupe_latest(frame, ["order_id"]).collect()}
    second = {r.order_id: r.value for r in tx.dedupe_latest(frame.orderBy("value", ascending=False), ["order_id"]).collect()}
    assert first["A"] == "new"
    assert first == second


def test_token_is_stable_keyed_and_not_a_plain_hash(spark):
    import hashlib

    frame = spark.createDataFrame([("CUST-1",)], "customer_id string")
    token = tx.tokenize(frame, "key-a").first().customer_token
    assert token == tx.token_of("key-a", "CUST-1")
    assert token != tx.token_of("key-b", "CUST-1")
    assert token != hashlib.sha256(b"CUST-1").hexdigest()


def orders(spark, rows):
    schema = "order_id string, order_total decimal(18,2), currency string, order_date date, created_at timestamp, customer_token string"
    return spark.createDataFrame(rows, schema)


def test_reconciliation_classifies_every_order(spark):
    day, when = date(2026, 12, 1), datetime(2026, 12, 1, 9)
    order_rows = [(i, Decimal("10.00"), "USD", day, when, "t") for i in ("matched", "mismatch", "no-items")]
    items = spark.createDataFrame(
        [("matched", 2, Decimal("5.00"), day), ("mismatch", 1, Decimal("9.00"), day), ("no-order", 1, Decimal("1.00"), day)],
        "order_id string, quantity int, unit_price decimal(18,2), order_date date",
    )
    result = {r.order_id: (r.reconciliation_status, r.order_date) for r in tx.reconcile(orders(spark, order_rows), items).collect()}
    assert {k: v[0] for k, v in result.items()} == {"matched": "matched", "mismatch": "mismatch", "no-items": "items_pending", "no-order": "order_pending"}
    assert all(v[1] == day for v in result.values())


def test_missing_fx_rate_leaves_usd_empty(spark):
    when = datetime(2026, 12, 1, 9)
    rows = [(n, Decimal("10.00"), "EUR", date(2026, 12, n), when, "t") for n in (1, 2)]
    fx = spark.createDataFrame([(date(2026, 12, 1), "EUR", Decimal("1.100000"))], "date date, currency string, rate_to_usd decimal(18,6)")
    result = {r.order_date.day: r.order_total_usd for r in tx.add_usd(orders(spark, rows), fx).collect()}
    assert result == {1: Decimal("11.00"), 2: None}


def test_region_is_taken_as_of_the_order_time(spark):
    dim = spark.createDataFrame(
        [("t", "US", "retail", datetime(1900, 1, 1), datetime(2026, 12, 15)), ("t", "EU", "retail", datetime(2026, 12, 15), datetime(9999, 12, 31))],
        "customer_token string, region string, segment string, valid_from timestamp, valid_to timestamp",
    )
    rows = [(str(d), Decimal("1.00"), "USD", date(2026, 12, d), datetime(2026, 12, d, 9), "t") for d in (10, 20)]
    result = {r.order_id: r.region_at_order for r in tx.add_point_in_time(orders(spark, rows), dim).collect()}
    assert result == {"10": "US", "20": "EU"}


def test_breaking_change_is_blocked_and_names_the_column():
    header = ["order_id", "item_id", "product_id", "quantity", "price", "updated_at"]
    with pytest.raises(BreakingSchemaChange, match="order_items.*unit_price"):
        load_contract(CONTRACTS, "order_items").check_header(header)


def test_additive_change_is_reported_and_allowed():
    contract = load_contract(CONTRACTS, "customers")
    assert contract.check_header(contract.required_header + ["favourite_colour"]) == ["favourite_colour"]
    assert contract.check_header(contract.required_header + ["loyalty_tier"]) == []


def test_deleted_customers_are_suppressed(spark):
    data = spark.createDataFrame([("CUST-1", "a"), ("CUST-12", "b")], "customer_id string, value string")
    deleted = spark.createDataFrame([("CUST-1", "DEL-abc")], "customer_id string, replacement_token string")
    assert [r.customer_id for r in tx.apply_deletions(data, deleted, drop=True).collect()] == ["CUST-12"]
    replaced = tx.apply_deletions(data, deleted, drop=False).orderBy("value").collect()
    assert [r.customer_id for r in replaced] == ["DEL-abc", "CUST-12"]
