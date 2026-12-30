"""Pure DataFrame transformations: no reads or writes, so they can be unit tested."""

from __future__ import annotations

import hashlib
import hmac

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

CORRUPT = "_corrupt"
TYPES = {
    "string": T.StringType(),
    "integer": T.IntegerType(),
    "decimal": T.DecimalType(18, 6),
    "timestamp": T.TimestampType(),
    "date": T.DateType(),
}
MONEY = T.DecimalType(18, 2)
TOLERANCE = 0.01  # largest difference still counted as a match


def csv_schema(header: list[str]) -> T.StructType:
    """Explicit all-string schema in file order; types are applied during validation."""
    fields = [T.StructField(name, T.StringType()) for name in header]
    return T.StructType(fields + [T.StructField(CORRUPT, T.StringType())])


def validate(df: DataFrame, contract) -> tuple[DataFrame, DataFrame]:
    """Split into (typed good rows, bad rows with a `reason` code)."""
    checks: list[Column] = []
    if CORRUPT in df.columns:
        checks.append(F.when(F.col(CORRUPT).isNotNull(), F.lit("MALFORMED_ROW")))

    typed: dict[str, Column] = {}
    for column in contract.columns:
        name = column["name"]
        if name not in df.columns:
            continue
        raw = F.trim(F.col(name).cast("string"))
        value = raw.cast(TYPES[column["type"]])
        typed[name] = value
        empty = raw.isNull() | (raw == "")
        if column["required"]:
            checks.append(F.when(empty, F.lit(f"MISSING_{name}")))
        checks.append(F.when(~empty & value.isNull(), F.lit(f"INVALID_{name}")))
        if "enum" in column:
            checks.append(F.when(~empty & ~raw.isin(column["enum"]), F.lit(f"UNKNOWN_{name}")))
        if "min" in column:
            checks.append(F.when(value < F.lit(column["min"]), F.lit(f"OUT_OF_RANGE_{name}")))

    flagged = df.withColumn("reason", F.coalesce(*checks))
    bad = flagged.where(F.col("reason").isNotNull())
    good = flagged.where(F.col("reason").isNull()).drop("reason", CORRUPT)
    for name, value in typed.items():
        good = good.withColumn(name, value)
    return good, bad


def dedupe_latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep the row with the latest updated_at. Ties are broken by row content, not arrival."""
    tiebreak = F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in sorted(df.columns)]), 256)
    window = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), tiebreak.desc())
    return df.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")


def token_of(key: str, value: str | None) -> str | None:
    """Keyed, stable pseudonym (HMAC-SHA256). Without the key it cannot be recreated."""
    if value is None:
        return None
    return hmac.new(key.encode(), value.encode(), hashlib.sha256).hexdigest()


def tokenize(df: DataFrame, key: str) -> DataFrame:
    udf = F.udf(lambda value: token_of(key, value), T.StringType())
    return df.withColumn("customer_token", udf("customer_id")).drop("customer_id")


def apply_deletions(df: DataFrame, deleted: DataFrame, drop: bool) -> DataFrame:
    """Honour deletion requests on newly arriving data.

    Snapshots: drop the person's row. Orders: keep the order but swap in the replacement id.
    `deleted` has columns customer_id and replacement_token.
    """
    if drop:
        return df.join(F.broadcast(deleted.select("customer_id")), "customer_id", "left_anti")
    return (
        df.join(F.broadcast(deleted.select("customer_id", "replacement_token")), "customer_id", "left")
        .withColumn("customer_id", F.coalesce("replacement_token", "customer_id"))
        .drop("replacement_token")
    )


def line_totals(items: DataFrame) -> DataFrame:
    return items.withColumn("line_total", (F.col("quantity") * F.col("unit_price")).cast(MONEY))


def reconcile(orders: DataFrame, items: DataFrame) -> DataFrame:
    """Classify every order id seen on either side.

    matched / mismatch / items_pending (no lines yet) / order_pending (no order yet).
    """
    sums = line_totals(items).groupBy("order_id").agg(
        F.sum("line_total").cast(MONEY).alias("items_total"),
        F.count("*").alias("item_count"),
        F.first("order_date").alias("item_date"),
    )
    joined = orders.join(sums, "order_id", "full_outer")
    difference = F.abs(F.col("order_total") - F.col("items_total"))
    return (
        joined.withColumn(
            "reconciliation_status",
            F.when(F.col("order_total").isNull(), "order_pending")
            .when(F.col("items_total").isNull(), "items_pending")
            .when(difference <= F.lit(TOLERANCE), "matched")
            .otherwise("mismatch"),
        )
        .withColumn("order_date", F.coalesce("order_date", "item_date"))
        .withColumn("item_count", F.coalesce("item_count", F.lit(0)))
        .drop("item_date")
    )


def add_usd(df: DataFrame, fx: DataFrame) -> DataFrame:
    """Convert with the rate of the order date. A missing rate leaves USD empty, never guessed."""
    rates = fx.select(F.col("date").alias("order_date"), "currency", F.col("rate_to_usd").alias("fx_rate"))
    return df.join(F.broadcast(rates), ["order_date", "currency"], "left").withColumn(
        "order_total_usd", (F.col("order_total") * F.col("fx_rate")).cast(MONEY)
    )


def add_point_in_time(orders: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """Attach the customer's region and segment as they were when the order was created.

    The customer key is skewed (one marketplace customer has about 5% of orders).
    Broadcasting the dimension avoids shuffling orders by that key at all.
    """
    dim = dim_customer.select(
        F.col("customer_token").alias("dim_token"),
        F.col("region").alias("region_at_order"),
        F.col("segment").alias("segment_at_order"),
        "valid_from",
        "valid_to",
    )
    condition = (
        (F.col("customer_token") == F.col("dim_token"))
        & (F.col("created_at") >= F.col("valid_from"))
        & (F.col("created_at") < F.col("valid_to"))
    )
    return orders.join(F.broadcast(dim), condition, "left").drop("dim_token", "valid_from", "valid_to")


def bad_fraction(good_count: int, bad_count: int) -> float:
    total = good_count + bad_count
    return bad_count / total if total else 0.0
