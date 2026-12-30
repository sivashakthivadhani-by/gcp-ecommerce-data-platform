"""Spark batch: raw -> validated, deduplicated, tokenized -> processed Parquet and BigQuery staging.

Order of work, so that a bad input publishes nothing:
  1. read and validate every input of this run
  2. write rejected rows to quarantine; stop here if any source is over its threshold
  3. rewrite only the affected order_date partitions in processed/
  4. load this run's staging tables, which SQL then merges into curated

Rerunning with the same inputs gives the same result.
"""

from __future__ import annotations

import argparse
import base64
import json
import re
from datetime import date, timedelta

from google.cloud import storage
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

import transforms as tx
from contracts import load_contract

ORDERS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_token", T.StringType()),
        T.StructField("order_status", T.StringType()),
        T.StructField("order_total", tx.MONEY),
        T.StructField("currency", T.StringType()),
        T.StructField("created_at", T.TimestampType()),
        T.StructField("updated_at", T.TimestampType()),
        T.StructField("source_run_id", T.StringType()),
        T.StructField("order_date", T.DateType()),
    ]
)
ITEMS_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("item_id", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("unit_price", tx.MONEY),
        T.StructField("updated_at", T.TimestampType()),
        T.StructField("order_date", T.DateType()),
    ]
)
FX_SCHEMA = T.StructType(
    [
        T.StructField("date", T.DateType()),
        T.StructField("currency", T.StringType()),
        T.StructField("rate_to_usd", T.DecimalType(18, 6)),
    ]
)


def log(message: str, severity: str = "INFO", **fields) -> None:
    print(json.dumps({"severity": severity, "message": message, "service": "spark", **fields}, default=str), flush=True)


class Job:
    def __init__(self, spark: SparkSession, args: argparse.Namespace):
        self.spark, self.args = spark, args
        self.gcs = storage.Client()
        self.contracts = {s: load_contract(".", s) for s in ("orders", "order_items", "customers", "products", "fx_rates")}
        self.summary: dict = {"run_id": args.run_id, "sources": {}, "added_columns": {}, "loaded": []}
        self.rejected: list[tuple[str, DataFrame]] = []

    # --- reading -------------------------------------------------------------

    def blobs(self, bucket: str, prefix: str) -> list[str]:
        return [b.name for b in self.gcs.list_blobs(bucket, prefix=prefix)]

    def published_files(self, source: str, day: str) -> list[str]:
        """Data files of every published revision of one source and date, oldest first."""
        names = set(self.blobs(self.args.raw_bucket, f"{source}/dt={day}/"))
        return [
            f"gs://{self.args.raw_bucket}/{n}"
            for n in sorted(names)
            if not n.endswith("_SUCCESS") and f"{n.rsplit('/', 1)[0]}/_SUCCESS" in names
        ]

    def check(self, source: str, frame: DataFrame) -> DataFrame:
        """Validate, remember the rejects and count them against the threshold."""
        good, bad = tx.validate(frame.cache(), self.contracts[source])
        good_count, bad_count = good.count(), bad.count()
        totals = self.summary["sources"].setdefault(source, {"good": 0, "bad": 0})
        totals["good"] += good_count
        totals["bad"] += bad_count
        if bad_count:
            self.rejected.append((source, bad))
        return good

    def read_csv(self, source: str, path: str) -> DataFrame:
        header = self.spark.read.text(path).first()[0].split(",")
        added = self.contracts[source].check_header(header)  # raises on a breaking change
        if added:
            self.summary["added_columns"][source] = added
        frame = (
            self.spark.read.schema(tx.csv_schema(header))
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", tx.CORRUPT)
            .csv(path)
        )
        return self.check(source, frame)

    def read_orders(self) -> DataFrame | None:
        """Pages listed in the manifest of each published window of this run."""
        pages, runs = [], []
        for window in self.args.orders_windows:
            manifest = json.loads(
                self.gcs.bucket(self.args.raw_bucket).blob(f"orders/{window}/manifest.json").download_as_bytes()
            )
            pages += [f"gs://{self.args.raw_bucket}/{p['name']}" for p in manifest["pages"] if p["records"]]
            runs.append((manifest["attempt"], manifest["run_id"]))
        if not pages:
            return None

        columns = [c["name"] for c in self.contracts["orders"].columns]
        record = T.StructType([T.StructField(c, T.StringType()) for c in columns])
        schema = T.StructType([T.StructField("data", T.ArrayType(record))])
        attempts = self.spark.createDataFrame(runs, "attempt string, source_run_id string")
        frame = (
            self.spark.read.schema(schema)
            .option("multiLine", True)
            .json(pages)
            .select(F.regexp_extract(F.input_file_name(), r"attempt(?:=|%3D)([0-9a-f]+)", 1).alias("attempt"), F.explode("data").alias("o"))
            .select("attempt", "o.*")
            .join(F.broadcast(attempts), "attempt", "left")
            .drop("attempt")
        )
        good = tx.apply_deletions(self.check("orders", frame), self.deletions, drop=False)
        return (
            tx.tokenize(good, self.token_key)
            .withColumn("order_total", F.col("order_total").cast(tx.MONEY))
            .withColumn("order_date", F.to_date("created_at"))
            .select(ORDERS_SCHEMA.fieldNames())
        )

    def read_items(self) -> DataFrame | None:
        frames = []
        for day in self.args.item_dates:
            for path in self.published_files("order_items", day):
                frames.append(self.read_csv("order_items", path).withColumn("order_date", F.lit(date.fromisoformat(day))))
        if not frames:
            return None
        items = frames[0]
        for frame in frames[1:]:
            items = items.unionByName(frame, allowMissingColumns=True)
        return items.withColumn("unit_price", F.col("unit_price").cast(tx.MONEY)).select(ITEMS_SCHEMA.fieldNames())

    def read_snapshot(self, source: str, day: str | None) -> DataFrame | None:
        files = self.published_files(source, day) if day else []
        if not files:
            return None
        return self.read_csv(source, files[-1]).withColumn("snapshot_date", F.lit(date.fromisoformat(day)))

    def read_fx(self) -> DataFrame | None:
        frames = []
        for day in self.args.fx_dates:
            files = self.published_files("fx_rates", day)
            if not files:
                continue
            body = self.spark.read.schema("date string, rates_to_usd map<string,string>").option("multiLine", True).json(files[-1])
            rows = body.select("date", F.explode("rates_to_usd").alias("currency", "rate_to_usd"))
            frames.append(self.check("fx_rates", rows))
        if not frames:
            return None
        fx = frames[0]
        for frame in frames[1:]:
            fx = fx.unionByName(frame)
        return fx.select("date", "currency", F.col("rate_to_usd").cast(T.DecimalType(18, 6)).alias("rate_to_usd"))

    # --- quality threshold -----------------------------------------------------

    def quarantine_and_gate(self) -> None:
        for source, bad in self.rejected:
            path = f"gs://{self.args.quarantine_bucket}/{source}/run_id={self.args.run_id}"
            bad.write.mode("append").json(path)
        over = []
        for source, counts in self.summary["sources"].items():
            fraction = tx.bad_fraction(counts["good"], counts["bad"])
            limit = self.contracts[source].quarantine_threshold if self.args.threshold is None else self.args.threshold
            counts["bad_fraction"] = round(fraction, 6)
            log("validated", source=source, **counts)
            if fraction > limit:
                over.append(f"{source}: {fraction:.2%} bad rows (limit {limit:.2%})")
        if over:
            self.write_summary("FAILED_QUALITY")
            log("quarantine threshold exceeded", "ERROR", details=over)
            raise SystemExit("quarantine threshold exceeded, nothing published: " + "; ".join(over))

    # --- processed layer -------------------------------------------------------

    def read_partitions(self, table: str, days: list[date], schema: T.StructType) -> DataFrame:
        base = f"gs://{self.args.processed_bucket}/{table}"
        paths = [
            f"{base}/order_date={d}"
            for d in days
            if self.blobs(self.args.processed_bucket, f"{table}/order_date={d}/")
        ]
        if not paths:
            return self.spark.createDataFrame([], schema)
        return self.spark.read.schema(schema).option("basePath", base).parquet(*paths)

    def upsert_partitions(self, table: str, new: DataFrame, keys: list[str], schema: T.StructType) -> list[date]:
        """Merge new rows into their order_date partitions and rewrite only those."""
        days = [r[0] for r in new.select("order_date").distinct().collect()]
        if not days:
            return []
        current = self.read_partitions(table, days, schema)
        merged = tx.dedupe_latest(current.unionByName(new), keys).localCheckpoint()  # detach from the input files
        (
            merged.repartition("order_date")
            .write.mode("overwrite")
            .partitionBy("order_date")
            .parquet(f"gs://{self.args.processed_bucket}/{table}")
        )
        return days

    # --- BigQuery ----------------------------------------------------------------

    def load(self, frame: DataFrame, dataset: str, name: str) -> None:
        table = f"{self.args.project}.{dataset}.{name}_{self.args.suffix}"
        frame.write.format("bigquery").option("table", table).option("writeMethod", "direct").mode("overwrite").save()
        self.summary["loaded"].append(name)
        log("loaded", table=table)

    @property
    def deletions(self) -> DataFrame:
        if not hasattr(self, "_deletions"):
            self._deletions = (
                self.spark.read.format("bigquery")
                .option("table", f"{self.args.project}.ops.deletion_requests")
                .load()
                .select("customer_id", "replacement_token")
                .cache()
            )
        return self._deletions

    @property
    def token_key(self) -> str:
        if not hasattr(self, "_token_key"):
            import google.auth
            from google.auth.transport.requests import AuthorizedSession

            credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
            url = f"https://secretmanager.googleapis.com/v1/{self.args.token_secret}:access"
            response = AuthorizedSession(credentials).get(url, timeout=30)
            response.raise_for_status()
            self._token_key = base64.b64decode(response.json()["payload"]["data"]).decode()
        return self._token_key

    def write_summary(self, status: str) -> None:
        self.summary["status"] = status
        self.gcs.bucket(self.args.system_bucket).blob(f"runs/{self.args.run_id}.json").upload_from_string(
            json.dumps(self.summary, default=str), content_type="application/json"
        )

    # --- the run ------------------------------------------------------------------

    def run(self) -> None:
        args = self.args
        orders = self.read_orders()
        items = self.read_items()
        customers = self.read_snapshot("customers", args.customers_date)
        products = self.read_snapshot("products", args.products_date)
        fx = self.read_fx()
        self.quarantine_and_gate()

        # Dimensions and reference data
        vault = None
        if customers is not None:
            customers = tx.apply_deletions(tx.dedupe_latest(customers, ["customer_id"]), self.deletions, drop=True)
            tokenized = tx.tokenize(customers, self.token_key)
            contact = customers.select("customer_id", F.col("customer_id").alias("id"), "name", "email", "phone", "address", "updated_at")
            vault = tx.tokenize(contact, self.token_key).withColumnRenamed("id", "customer_id")  # keeps both
            customers = tokenized.drop("name", "email", "phone", "address")
            customers.write.mode("overwrite").parquet(f"gs://{args.processed_bucket}/customers/dt={args.customers_date}")
            self.load(customers, "staging", "customers")
            self.load(vault, "pii_vault", "customer_stg")
        if products is not None:
            products = tx.dedupe_latest(products, ["product_id"]).withColumn("list_price", F.col("list_price").cast(tx.MONEY))
            products.write.mode("overwrite").parquet(f"gs://{args.processed_bucket}/products/dt={args.products_date}")
            self.load(products, "staging", "products")
        if fx is not None:
            for day in [r[0] for r in fx.select("date").distinct().collect()]:
                fx.where(F.col("date") == F.lit(day)).coalesce(1).write.mode("overwrite").parquet(
                    f"gs://{args.processed_bucket}/fx_rates/dt={day}"
                )
            self.load(fx, "staging", "fx_rates")

        # Orders and items
        order_days = self.upsert_partitions("orders", orders, ["order_id"], ORDERS_SCHEMA) if orders is not None else []
        item_days = self.upsert_partitions("order_items", items, ["order_id", "item_id"], ITEMS_SCHEMA) if items is not None else []
        fx_days = [date.fromisoformat(d) for d in args.fx_dates]
        affected = sorted(set(order_days) | set(item_days) | set(fx_days))
        self.summary["affected_dates"] = [str(d) for d in affected]
        if affected:
            self.publish_facts(affected, set(item_days) | set(fx_days))
        self.write_summary("SUCCESS")

    def publish_facts(self, affected: list[date], line_days: set[date]) -> None:
        args = self.args
        orders = self.read_partitions("orders", affected, ORDERS_SCHEMA).cache()
        items = self.read_partitions("order_items", affected, ITEMS_SCHEMA).cache()

        fx_paths = [
            f"gs://{args.processed_bucket}/fx_rates/dt={d}"
            for d in affected
            if self.blobs(args.processed_bucket, f"fx_rates/dt={d}/")
        ]
        fx = self.spark.read.schema(FX_SCHEMA).parquet(*fx_paths) if fx_paths else self.spark.createDataFrame([], FX_SCHEMA)

        facts = tx.add_usd(tx.reconcile(orders, items), fx).withColumn("processing_run_id", F.lit(args.run_id))

        dim = (
            self.spark.read.format("bigquery")
            .option("table", f"{args.project}.curated.dim_customer")
            .load()
            .select("customer_token", "region", "segment", "valid_from", "valid_to")
        )
        enriched = tx.add_point_in_time(facts, dim).cache()
        (
            enriched.repartition("order_date")
            .write.mode("overwrite")
            .partitionBy("order_date")
            .parquet(f"gs://{args.processed_bucket}/order_facts")
        )
        self.load(facts, "staging", "order_facts")

        # Lines only change when items, rates or brand-new orders arrive.
        recent = date.today() - timedelta(days=2)
        days = sorted(line_days | {d for d in affected if d >= recent})
        lines = tx.line_totals(items.where(F.col("order_date").isin(days)))
        keys = facts.select("order_id", "currency", "fx_rate")
        lines = (
            lines.join(keys, "order_id", "left")
            .withColumn("line_total_usd", (F.col("line_total") * F.col("fx_rate")).cast(tx.MONEY))
            .drop("fx_rate")
            .withColumn("processing_run_id", F.lit(args.run_id))
        )
        self.load(lines, "staging", "order_lines")
        self.summary["line_dates"] = [str(d) for d in days]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run-id", "project", "raw-bucket", "processed-bucket", "quarantine-bucket", "system-bucket", "token-secret"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--orders-windows", default="", help="comma separated window=<start>_<end> folders")
    parser.add_argument("--item-dates", default="")
    parser.add_argument("--fx-dates", default="")
    parser.add_argument("--customers-date")
    parser.add_argument("--products-date")
    parser.add_argument("--threshold", type=float, help="override the contracts' quarantine threshold")
    args = parser.parse_args(argv)
    args.orders_windows = [w for w in args.orders_windows.split(",") if w]
    args.item_dates = [d for d in args.item_dates.split(",") if d]
    args.fx_dates = [d for d in args.fx_dates.split(",") if d]
    args.suffix = re.sub(r"[^A-Za-z0-9]", "_", args.run_id)
    return args


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName(f"process-{args.run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        # Upper case: the BigQuery connector also reads this setting and is case sensitive.
        .config("spark.sql.sources.partitionOverwriteMode", "DYNAMIC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.shuffle.partitions", "32")
        # Standard UTC timestamps, readable by BigQuery and pyarrow alike.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .getOrCreate()
    )
    log("run started", run_id=args.run_id)
    Job(spark, args).run()
    log("run finished", run_id=args.run_id)


if __name__ == "__main__":
    main()
