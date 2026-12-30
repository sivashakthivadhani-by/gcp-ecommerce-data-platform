"""Incremental, idempotent extraction of one `updated_at` window from the Orders API.

Layout under the raw bucket:
  orders/window=<start>_<end>/attempt=<id>/page-00001.json   raw responses
  orders/window=<start>_<end>/manifest.json                  pages of the successful attempt
  orders/window=<start>_<end>/_SUCCESS                       written last: the publish signal
Readers only use pages listed in a manifest that has a _SUCCESS marker.
"""

from __future__ import annotations

import hashlib
import json
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import requests

from platformlib.jsonlog import get_logger
from platformlib.lease import Lease

log = get_logger("orders-extractor")

# Safe to retry: the request is a GET and these are temporary conditions.
RETRYABLE = {429, 500, 502, 503, 504}


class ExtractionError(Exception):
    pass


@dataclass(frozen=True)
class Settings:
    api_url: str
    token: str
    page_size: int = 500
    rate_limit_rps: float = 2.0
    max_attempts: int = 8
    request_timeout: float = 20.0
    backoff_base: float = 1.0
    backoff_cap: float = 30.0
    fail_after_page: int = 0  # failure drill: stop abruptly after this many pages


def parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def split_windows(start: datetime, end: datetime, minutes: int) -> list[tuple[datetime, datetime]]:
    """Cut [start, end) into contiguous windows aligned to midnight, for backfills."""
    if start >= end:
        raise ValueError("start must be earlier than end")
    step = timedelta(minutes=minutes)
    midnight = start.replace(hour=0, minute=0, second=0, microsecond=0)
    lower = midnight + step * ((start - midnight) // step)
    windows = []
    while lower < end:
        windows.append((max(lower, start), min(lower + step, end)))
        lower += step
    return windows


def window_path(start: datetime, end: datetime) -> str:
    return f"orders/window={start:%Y%m%dT%H%M%S}_{end:%Y%m%dT%H%M%S}"


class RateLimiter:
    """Spaces requests evenly so that this process never exceeds `rps`."""

    def __init__(self, rps: float, clock=time.monotonic, sleep=time.sleep):
        self.interval, self.clock, self.sleep = 1.0 / rps, clock, sleep
        self.next_at = 0.0

    def wait(self) -> None:
        now = self.clock()
        if now < self.next_at:
            self.sleep(self.next_at - now)
            now = self.next_at
        self.next_at = now + self.interval


def backoff_delay(attempt: int, retry_after: float | None, settings: Settings, rng=random) -> float:
    """Exponential backoff with full jitter, never shorter than Retry-After."""
    ceiling = min(settings.backoff_cap, settings.backoff_base * 2 ** (attempt - 1))
    delay = rng.uniform(0, ceiling)
    if retry_after is not None:
        delay = retry_after + rng.uniform(0, settings.backoff_base)
    return delay


class Client:
    def __init__(self, settings: Settings, session=None, sleep=time.sleep, clock=time.monotonic):
        self.settings = settings
        self.session = session or requests.Session()
        self.sleep = sleep
        self.limiter = RateLimiter(settings.rate_limit_rps, clock, sleep)
        self.stats = {"requests": 0, "http_429": 0, "http_5xx": 0, "timeouts": 0}

    def get_page(self, params: dict, before_attempt=lambda: None) -> bytes:
        s = self.settings
        url = f"{s.api_url.rstrip('/')}/v1/orders"
        headers = {"Authorization": f"Bearer {s.token}"}
        for attempt in range(1, s.max_attempts + 1):
            before_attempt()
            self.limiter.wait()
            self.stats["requests"] += 1
            retry_after = None
            try:
                response = self.session.get(url, params=params, headers=headers, timeout=s.request_timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                self.stats["timeouts"] += 1
                reason = type(exc).__name__
            else:
                if response.status_code == 200:
                    return response.content
                if response.status_code not in RETRYABLE:
                    raise ExtractionError(f"HTTP {response.status_code} is not retryable")
                if response.status_code == 429:
                    self.stats["http_429"] += 1
                    header = response.headers.get("Retry-After")
                    retry_after = float(header) if header else None
                else:
                    self.stats["http_5xx"] += 1
                reason = f"HTTP {response.status_code}"

            if attempt == s.max_attempts:
                raise ExtractionError(f"gave up after {attempt} attempts, last error: {reason}")
            delay = backoff_delay(attempt, retry_after, s)
            log.warning(
                "retrying", extra={"fields": {"reason": reason, "attempt": attempt, "delay_s": round(delay, 2)}}
            )
            self.sleep(delay)
        raise ExtractionError("max_attempts must be at least 1")


def extract(store, client: Client, start: datetime, end: datetime, owner: str, force: bool = False, crash=None) -> dict:
    """Extract one window and publish it atomically. Returns the manifest."""
    base = window_path(start, end)
    fields = {"window_start": start.isoformat(), "window_end": end.isoformat()}
    lease = Lease(store, f"{base}/_LOCK", owner)
    lease.acquire()
    held = True
    try:
        if store.exists(f"{base}/_SUCCESS") and not force:
            log.info("window already published", extra={"fields": fields})
            return json.loads(store.read(f"{base}/manifest.json")[0])

        attempt_id = uuid.uuid4().hex[:12]
        pages, records, token = [], 0, None
        while True:
            params = {
                "updated_after": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "updated_before": end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "page_size": client.settings.page_size,
            }
            if token:
                params["page_token"] = token
            content = client.get_page(params, before_attempt=lease.renew)
            body = json.loads(content)

            name = f"{base}/attempt={attempt_id}/page-{len(pages) + 1:05d}.json"
            store.write(name, content)
            pages.append({"name": name, "records": len(body["data"]), "sha256": hashlib.sha256(content).hexdigest()})
            records += len(body["data"])
            log.info("page stored", extra={"fields": {**fields, "page": len(pages), "records": len(body["data"])}})

            if crash and len(pages) == client.settings.fail_after_page:
                held = False  # a killed process releases nothing
                crash()
            token = body["next_page_token"]
            if not token:
                break

        manifest = {
            **fields,
            "run_id": owner,
            "attempt": attempt_id,
            "pages": pages,
            "page_count": len(pages),
            "record_count": records,
            "published_at": datetime.now(timezone.utc).isoformat(),
        }
        lease.renew()
        store.write(f"{base}/manifest.json", json.dumps(manifest).encode())
        store.write(f"{base}/_SUCCESS", json.dumps({"attempt": attempt_id, "record_count": records}).encode())
        log.info(
            "window published",
            extra={"fields": {**fields, "pages": len(pages), "record_count": records, **client.stats}},
        )
        return manifest
    finally:
        if held:
            lease.release()
