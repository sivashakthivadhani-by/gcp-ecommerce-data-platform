"""Simulated file drops, run as a Cloud Run job.

  tick                 write whatever is due now (used by Cloud Scheduler every hour)
  generate --source X  write one source for a date or date range, on demand
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import numpy as np

import files
from landing import Landing
from platformlib.jsonlog import get_logger
from shopsim import generator as gen

log = get_logger("file-generator")

SOURCES = ("order_items", "customers", "products", "fx_rates")
NUMERIC_COLUMN = {"order_items": 3, "customers": 8, "products": 3}


@dataclass
class Settings:
    malformed_rate: float = 0.0005
    late_probability: float = 0.2
    max_delay_hours: int = 6
    correction_probability: float = 0.3
    fx_missing_probability: float = 0.03
    drift_loyalty_tier: bool = False
    drift_price_rename: bool = False

    @classmethod
    def from_env(cls) -> "Settings":
        settings = cls()
        for name, default in settings.__dict__.items():
            raw = os.getenv(name.upper())
            if raw is None:
                continue
            value = raw.lower() == "true" if isinstance(default, bool) else type(default)(raw)
            setattr(settings, name, value)
        return settings


def write(cfg: gen.SimConfig, settings: Settings, landing: Landing, source: str, day: int, revision: int = 0):
    """Write one file and then its _SUCCESS marker."""
    if source == "order_items":
        lines = files.order_items(cfg, day, revision, settings.drift_price_rename)
    elif source == "customers":
        lines = files.customers(cfg, day, settings.drift_loyalty_tier)
    elif source == "products":
        lines = files.products(cfg, day)
    else:
        lines = files.fx_rates(cfg, day)

    extension = "json" if source == "fx_rates" else "csv"
    malformed = 0
    if source in NUMERIC_COLUMN:
        rng = np.random.default_rng([cfg.seed, 91, day, revision])
        malformed = files.corrupt(lines, settings.malformed_rate, rng, NUMERIC_COLUMN[source])

    body = ("\n".join(lines) + "\n").encode()
    rows = len(lines) - 1 if extension == "csv" else 1
    folder = f"{source}/dt={cfg.date_of(day).isoformat()}/rev={revision:03d}"
    name = f"{folder}/{source}.{extension}"
    landing.write(name, body)
    marker = {
        "file": name,
        "row_count": rows,
        "sha256": hashlib.sha256(body).hexdigest(),
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    landing.write(f"{folder}/_SUCCESS", json.dumps(marker).encode())
    log.info("file written", extra={"fields": {**marker, "source": source, "injected_bad_rows": malformed}})


def arrival_delay(cfg: gen.SimConfig, settings: Settings, day: int) -> int:
    """Hours by which the items file of `day` is late. Fixed per day, so ticks agree."""
    chance = random.Random(f"{cfg.seed}:late:{day}")
    if chance.random() >= settings.late_probability:
        return 0
    return chance.randint(1, settings.max_delay_hours)


def tick(cfg: gen.SimConfig, settings: Settings, landing: Landing, now: datetime) -> None:
    """Write every file that is due by `now` and not there yet."""
    today = cfg.day_index(now.date())
    yesterday = today - 1
    due: list[tuple[str, int]] = [("customers", today)]

    if cfg.date_of(today).weekday() == 6:  # Sunday
        due.append(("products", today))

    if random.Random(f"{cfg.seed}:fx:{today}").random() >= settings.fx_missing_probability:
        due.append(("fx_rates", today))
    else:
        log.warning("fx file withheld", extra={"fields": {"date": str(cfg.date_of(today))}})

    # Items are due at 02:00 UTC for the previous day, possibly late.
    if now.hour >= 2 + arrival_delay(cfg, settings, yesterday):
        due.append(("order_items", yesterday))

    for source, day in due:
        if not landing.exists(f"{source}/dt={cfg.date_of(day).isoformat()}/rev=000/_SUCCESS"):
            write(cfg, settings, landing, source, day)

    # Once a day, sometimes resend a corrected items file for one of D-1..D-7.
    chance = random.Random(f"{cfg.seed}:correction:{today}")
    if now.hour == 3 and chance.random() < settings.correction_probability:
        day = yesterday - chance.randint(1, 7)
        if not landing.exists(f"order_items/dt={cfg.date_of(day).isoformat()}/rev={today:03d}/_SUCCESS"):
            write(cfg, settings, landing, "order_items", day, revision=today)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("tick")
    generate = commands.add_parser("generate")
    generate.add_argument("--source", choices=SOURCES, required=True)
    generate.add_argument("--date", type=date.fromisoformat, required=True)
    generate.add_argument("--end-date", type=date.fromisoformat)
    generate.add_argument("--revision", type=int, default=0, help="above 0 writes a corrected file")
    generate.add_argument("--malformed-rate", type=float)
    args = parser.parse_args(argv)

    cfg = gen.SimConfig.from_env()
    settings = Settings.from_env()
    landing = Landing(os.environ["LANDING_URI"])

    if args.command == "tick":
        tick(cfg, settings, landing, datetime.now(timezone.utc))
        return
    if args.malformed_rate is not None:
        settings.malformed_rate = args.malformed_rate
    value = args.date
    while value <= (args.end_date or args.date):
        write(cfg, settings, landing, args.source, cfg.day_index(value), args.revision)
        value += timedelta(days=1)


if __name__ == "__main__":
    main()
