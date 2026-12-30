"""Builds the contents of each source file."""

from __future__ import annotations

import csv
import io
import json
from datetime import datetime, timezone
from functools import lru_cache

import numpy as np
from faker import Faker

from shopsim import generator as gen

ITEM_COLUMNS = ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"]
CUSTOMER_COLUMNS = [
    "customer_id", "name", "email", "phone", "address",
    "region", "segment", "marketing_consent", "updated_at",
]  # fmt: skip
PRODUCT_COLUMNS = ["product_id", "product_name", "category", "list_price", "updated_at"]


def timestamp(epoch: int) -> str:
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def to_csv(header: list[str], rows) -> list[str]:
    """Render to a list of lines so that individual rows can be corrupted."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().splitlines()


def corrupt(lines: list[str], rate: float, rng: np.random.Generator, numeric_column: int) -> int:
    """Damage a share of data rows in place: bad number, broken quoting or missing column."""
    data_rows = len(lines) - 1
    count = int(round(data_rows * rate))
    if count == 0:
        return 0
    for i, row in enumerate(rng.choice(data_rows, size=count, replace=False) + 1):
        fields = lines[row].split(",")
        kind = i % 3
        if kind == 0:
            fields[min(numeric_column, len(fields) - 1)] = "not-a-number"
            lines[row] = ",".join(fields)
        elif kind == 1:
            lines[row] = '"' + lines[row]
        else:
            lines[row] = ",".join(fields[:-2])
    return count


def order_items(cfg: gen.SimConfig, day: int, corrected_revision: int = 0, price_renamed: bool = False):
    """Lines for the orders created on `day`. A corrected file changes about 1% of lines."""
    orders = gen.orders_for_day(cfg, day)
    quantity = orders.quantity.copy()
    updated = orders.item_updated.copy()
    if corrected_revision:
        rng = np.random.default_rng([cfg.seed, 90, day, corrected_revision])
        changed = rng.choice(len(quantity), size=max(1, len(quantity) // 100), replace=False)
        quantity[changed] += 1
        updated[changed] = int(datetime.now(timezone.utc).timestamp())

    rows = (
        (
            gen.order_id(day, int(o)),
            f"ITEM-{n}",
            gen.product_id(int(p)),
            int(q),
            f"{price:.2f}",
            timestamp(u),
        )
        for o, n, p, q, price, u in zip(
            orders.item_order, orders.item_no, orders.product, quantity, orders.unit_price, updated
        )
    )
    header = list(ITEM_COLUMNS)
    if price_renamed:
        header[header.index("unit_price")] = "price"
    lines = to_csv(header, rows)

    # A few lines belong to orders that the API never returns.
    orphans = max(1, len(quantity) // 5000)
    lines += to_csv(
        header,
        (
            (gen.order_id(day, cfg.orders_per_day + i), "ITEM-1", "P1", 1, "10.00", timestamp(cfg.epoch(day)))
            for i in range(orphans)
        ),
    )[1:]
    return lines


@lru_cache(maxsize=1)
def _pii_pools(seed: int):
    fake = Faker("en_US")
    fake.seed_instance(seed)
    firsts = [fake.first_name() for _ in range(1000)]
    lasts = [fake.last_name() for _ in range(1000)]
    streets = [fake.street_name() for _ in range(3000)]
    cities = [fake.city() for _ in range(500)]
    return firsts, lasts, streets, cities


def customers(cfg: gen.SimConfig, day: int, loyalty_tier: bool = False):
    """Full snapshot. All personal data is synthetic (Faker pools and reserved domains)."""
    firsts, lasts, streets, cities = _pii_pools(cfg.seed)
    snapshot = gen.customers_on(cfg, day)

    def rows():
        for i, region, segment, consent, updated in zip(
            snapshot.index.tolist(),
            snapshot.region.tolist(),
            snapshot.segment.tolist(),
            snapshot.consent.tolist(),
            snapshot.updated.tolist(),
        ):
            first = firsts[i % len(firsts)]
            last = lasts[(i // len(firsts) + i) % len(lasts)]
            row = [
                gen.customer_id(i),
                f"{first} {last}",
                f"{first}.{last}.{i + 1}@example.com".lower(),
                f"+1-555-{i % 10000:04d}",
                f"{i % 9999 + 1} {streets[i % len(streets)]}, {cities[i % len(cities)]}",
                gen.REGIONS[region],
                "marketplace" if i == 0 else gen.SEGMENTS[segment],
                "Y" if consent else "N",
                timestamp(updated),
            ]
            if loyalty_tier:
                row.append(("bronze", "silver", "gold")[i % 3])
            yield row

    header = CUSTOMER_COLUMNS + (["loyalty_tier"] if loyalty_tier else [])
    return to_csv(header, rows())


def products(cfg: gen.SimConfig, day: int):
    """Full catalog. Products launched today or later are not listed yet."""
    price, category = gen.product_catalog(cfg, day // 7)
    listed = cfg.base_products + day * cfg.new_products_per_day
    updated = timestamp(cfg.epoch(day - day % 7))
    rows = (
        (
            gen.product_id(i),
            f"{gen.CATEGORIES[category[i]]} item {i + 1}",
            gen.CATEGORIES[category[i]],
            f"{price[i]:.2f}",
            updated,
        )
        for i in range(listed)
    )
    return to_csv(PRODUCT_COLUMNS, rows)


def fx_rates(cfg: gen.SimConfig, day: int) -> list[str]:
    rates = gen.fx_rates(cfg, day)
    body = {
        "date": cfg.date_of(day).isoformat(),
        "base": "USD",
        "rates_to_usd": {code: float(rates[i]) for i, code in enumerate(gen.CURRENCIES)},
    }
    return [json.dumps(body)]
