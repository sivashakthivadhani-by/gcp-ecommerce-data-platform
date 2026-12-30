"""Deterministic e-commerce data generator shared by the source services.

Every value is derived from (seed, stream, day), so the Orders API and the file
generator agree with each other without a shared database, and any run can be
reproduced exactly.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache

import numpy as np

STATUSES = ("placed", "completed", "cancelled", "refunded")
PLACED, COMPLETED, CANCELLED, REFUNDED = range(4)

CURRENCIES = ("USD", "EUR", "GBP", "INR")
CURRENCY_WEIGHTS = (0.50, 0.20, 0.10, 0.20)
BASE_FX = (1.0, 1.08, 1.27, 0.012)

REGIONS = ("US", "EU", "UK", "IN")
SEGMENTS = ("retail", "wholesale", "vip")
CATEGORIES = ("Home", "Electronics", "Toys", "Books", "Apparel", "Sports", "Beauty", "Grocery")

DAY = 86_400
NEVER = np.iinfo(np.int64).max

# Independent random streams, so changing one kind of data does not shift another.
_ORDERS, _FX, _PRODUCT, _PRICE_WEEK, _CUSTOMER, _CUSTOMER_CHANGE = range(1, 7)


@dataclass(frozen=True)
class SimConfig:
    seed: int = 42
    start: date = date(2026, 10, 31)
    days: int = 100  # history plus days that "arrive" later
    orders_per_day: int = 16_700  # about 1,000,000 orders over 60 days
    base_customers: int = 200_000
    new_customers_per_day: int = 50
    new_customer_lag_days: int = 3  # days before a new customer appears in a snapshot
    base_products: int = 5_000
    new_products_per_day: int = 10
    marketplace_share: float = 0.05
    mismatch_rate: float = 0.002  # orders whose total differs from their items

    @classmethod
    def from_env(cls) -> "SimConfig":
        values: dict = {}
        for name, default in cls().__dict__.items():
            raw = os.getenv(f"SIM_{name.upper()}")
            if raw is not None:
                values[name] = date.fromisoformat(raw) if name == "start" else type(default)(raw)
        return cls(**values)

    def day_index(self, value: date) -> int:
        return (value - self.start).days

    def date_of(self, day: int) -> date:
        return self.start + timedelta(days=day)

    def epoch(self, day: int) -> int:
        midnight = datetime.combine(self.date_of(day), datetime.min.time(), tzinfo=timezone.utc)
        return int(midnight.timestamp())


def _rng(cfg: SimConfig, stream: int, day: int = 0) -> np.random.Generator:
    return np.random.default_rng([cfg.seed, stream, day])


def customer_id(index: int) -> str:
    return f"CUST-{index + 1}"


def product_id(index: int) -> str:
    return f"P{index + 1}"


def order_id(day: int, sequence: int) -> str:
    return f"ORD-{day:04d}-{sequence:05d}"


# --- FX and product reference data -------------------------------------------


def fx_rates(cfg: SimConfig, day: int) -> np.ndarray:
    """Rate to USD for each currency on a given day."""
    noise = 1 + _rng(cfg, _FX, day).normal(0, 0.004, len(CURRENCIES))
    rates = np.round(np.array(BASE_FX) * noise, 6)
    rates[0] = 1.0
    return rates


@lru_cache(maxsize=4)
def _product_base(cfg: SimConfig) -> tuple[np.ndarray, np.ndarray]:
    size = cfg.base_products + cfg.days * cfg.new_products_per_day
    rng = _rng(cfg, _PRODUCT)
    price = np.round(np.exp(rng.normal(3.3, 0.8, size)), 2)
    category = rng.integers(0, len(CATEGORIES), size)
    return price, category


@lru_cache(maxsize=32)
def product_catalog(cfg: SimConfig, week: int) -> tuple[np.ndarray, np.ndarray]:
    """USD list price and category of every product after `week` weekly changes."""
    price, category = (a.copy() for a in _product_base(cfg))
    for w in range(1, week + 1):
        rng = _rng(cfg, _PRICE_WEEK, w)
        repriced = rng.choice(len(price), size=len(price) // 100, replace=False)
        price[repriced] = np.round(price[repriced] * rng.uniform(0.9, 1.1, len(repriced)), 2)
        moved = rng.choice(len(price), size=len(price) // 200, replace=False)
        category[moved] = rng.integers(0, len(CATEGORIES), len(moved))
    return price, category


# --- Orders and order items --------------------------------------------------


@dataclass(frozen=True)
class DayOrders:
    """All orders created on one day, as parallel arrays.

    An order is `placed` at `created`, moves to `s1` at `t1` and to `s2` at `t2`.
    """

    created: np.ndarray
    t1: np.ndarray
    s1: np.ndarray
    t2: np.ndarray
    s2: np.ndarray
    customer: np.ndarray
    currency: np.ndarray
    total: np.ndarray
    item_order: np.ndarray  # position of the parent order within the day
    item_no: np.ndarray
    product: np.ndarray
    quantity: np.ndarray
    unit_price: np.ndarray
    item_updated: np.ndarray


def _customers_for(cfg: SimConfig, day: int, rng: np.random.Generator, n: int) -> np.ndarray:
    # Index 0 is the marketplace customer that causes the skew.
    customer = rng.integers(1, cfg.base_customers, n)

    # A few orders come from customers who are not in any snapshot yet.
    first_new_day = max(0, day - cfg.new_customer_lag_days + 1)
    low = cfg.base_customers + first_new_day * cfg.new_customers_per_day
    high = cfg.base_customers + (day + 1) * cfg.new_customers_per_day
    is_new = rng.random(n) < 0.005
    customer[is_new] = rng.integers(low, high, int(is_new.sum()))

    customer[rng.random(n) < cfg.marketplace_share] = 0
    return customer


def _products_for(cfg: SimConfig, day: int, rng: np.random.Generator, n: int) -> np.ndarray:
    product = rng.integers(0, cfg.base_products, n)

    # Recently launched products are sold before the weekly catalog lists them.
    low = cfg.base_products + max(0, day - 6) * cfg.new_products_per_day
    high = cfg.base_products + (day + 1) * cfg.new_products_per_day
    is_new = rng.random(n) < 0.01
    product[is_new] = rng.integers(low, high, int(is_new.sum()))
    return product


@lru_cache(maxsize=128)
def orders_for_day(cfg: SimConfig, day: int) -> DayOrders:
    rng = _rng(cfg, _ORDERS, day)
    n = cfg.orders_per_day

    created = np.sort(rng.integers(0, DAY, n)) + cfg.epoch(day)
    customer = _customers_for(cfg, day, rng, n)
    currency = rng.choice(len(CURRENCIES), size=n, p=CURRENCY_WEIGHTS)

    # Lifecycle: 93% complete, 5% cancel, 2% stay placed; 4% of completed are refunded.
    outcome = rng.random(n)
    t1 = np.full(n, NEVER, dtype=np.int64)
    s1 = np.full(n, PLACED, dtype=np.int8)
    completed = outcome < 0.93
    cancelled = (outcome >= 0.93) & (outcome < 0.98)
    t1[completed] = created[completed] + rng.integers(300, 36 * 3600, int(completed.sum()))
    s1[completed] = COMPLETED
    t1[cancelled] = created[cancelled] + rng.integers(300, DAY, int(cancelled.sum()))
    s1[cancelled] = CANCELLED

    refunded = completed & (rng.random(n) < 0.04)
    t2 = np.full(n, NEVER, dtype=np.int64)
    s2 = np.full(n, PLACED, dtype=np.int8)
    t2[refunded] = created[refunded] + rng.integers(2 * DAY, 30 * DAY, int(refunded.sum()))
    s2[refunded] = REFUNDED

    per_order = rng.choice([1, 2, 3, 4], size=n, p=[0.5, 0.3, 0.15, 0.05])
    lines = int(per_order.sum())
    item_order = np.repeat(np.arange(n), per_order)
    item_no = np.arange(lines) - np.repeat(np.cumsum(per_order) - per_order, per_order) + 1
    product = _products_for(cfg, day, rng, lines)
    quantity = rng.choice([1, 2, 3], size=lines, p=[0.7, 0.2, 0.1])

    price_usd, _ = product_catalog(cfg, day // 7)
    unit_price = np.round(price_usd[product] / fx_rates(cfg, day)[currency[item_order]], 2)
    total = np.round(np.bincount(item_order, weights=quantity * unit_price, minlength=n), 2)

    wrong = rng.random(n) < cfg.mismatch_rate
    total[wrong] = np.round(total[wrong] * 1.1, 2)

    item_updated = created[item_order] + rng.integers(0, 120, lines)

    return DayOrders(
        created, t1, s1, t2, s2, customer, currency, total,
        item_order, item_no, product, quantity, unit_price, item_updated,
    )  # fmt: skip


# --- Customers ----------------------------------------------------------------


@dataclass(frozen=True)
class Customers:
    """State of the customer base as a snapshot taken on `day` would show it."""

    index: np.ndarray
    region: np.ndarray
    segment: np.ndarray
    consent: np.ndarray
    updated: np.ndarray


def customers_on(cfg: SimConfig, day: int) -> Customers:
    size = cfg.base_customers + cfg.days * cfg.new_customers_per_day
    rng = _rng(cfg, _CUSTOMER)
    region = rng.integers(0, len(REGIONS), size)
    segment = rng.choice(len(SEGMENTS), size=size, p=[0.8, 0.15, 0.05])
    consent = rng.random(size) < 0.6
    updated = np.full(size, cfg.epoch(0), dtype=np.int64)

    # About 0.5% of customers change region or consent each day.
    for d in range(1, day + 1):
        change = _rng(cfg, _CUSTOMER_CHANGE, d)
        picked = change.choice(cfg.base_customers, size=cfg.base_customers // 200, replace=False)
        half = len(picked) // 2
        moved, toggled = picked[:half], picked[half:]
        region[moved] = (region[moved] + change.integers(1, len(REGIONS), len(moved))) % len(REGIONS)
        consent[toggled] = ~consent[toggled]
        updated[picked] = cfg.epoch(d)

    visible_new = max(0, day - cfg.new_customer_lag_days + 1) * cfg.new_customers_per_day
    index = np.arange(min(size, cfg.base_customers + visible_new))
    return Customers(index, region[index], segment[index], consent[index], updated[index])
