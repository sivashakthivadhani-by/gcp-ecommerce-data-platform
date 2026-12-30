"""Pagination, retry and backoff, windows and idempotency, against a mocked API."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "services" / p) for p in ("common", "orders-extractor")]

from extractor import (  # noqa: E402
    Client,
    ExtractionError,
    RateLimiter,
    Settings,
    backoff_delay,
    extract,
    split_windows,
    window_path,
)
from platformlib.lease import Lease, LeaseHeld  # noqa: E402
from platformlib.objectstore import LocalStore  # noqa: E402

START = datetime(2026, 12, 1, tzinfo=timezone.utc)
END = datetime(2026, 12, 2, tzinfo=timezone.utc)
SETTINGS = Settings(api_url="http://api", token="t", page_size=2)


class Response:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code, self.headers = status, headers or {}
        self.content = json.dumps(body or {}).encode()


class FakeApi:
    """75 pages of 2 orders. `faults` are consumed before real responses."""

    def __init__(self, pages=75, faults=()):
        self.pages, self.faults, self.calls = pages, list(faults), 0

    def get(self, url, params, headers, timeout):
        self.calls += 1
        if self.faults:
            fault = self.faults.pop(0)
            if isinstance(fault, Exception):
                raise fault
            return fault
        page = int(params.get("page_token", 0))
        data = [{"order_id": f"ORD-{page}-{i}"} for i in range(params["page_size"])]
        following = str(page + 1) if page + 1 < self.pages else None
        return Response(body={"data": data, "next_page_token": following})


def client(api, **overrides):
    slept = []
    built = Client(Settings(**{**SETTINGS.__dict__, **overrides}), session=api, sleep=slept.append, clock=lambda: 0.0)
    built.slept = slept
    return built


def published_orders(store, start=START, end=END):
    base = window_path(start, end)
    if not store.exists(f"{base}/_SUCCESS"):
        return None
    manifest = json.loads(store.read(f"{base}/manifest.json")[0])
    return [row["order_id"] for page in manifest["pages"] for row in json.loads(store.read(page["name"])[0])["data"]]


def test_follows_every_page(tmp_path):
    store, api = LocalStore(tmp_path), FakeApi()
    manifest = extract(store, client(api), START, END, "run-1")
    assert (manifest["page_count"], manifest["record_count"], api.calls) == (75, 150, 75)
    assert len(set(published_orders(store))) == 150


def test_retries_temporary_errors_and_honours_retry_after(tmp_path):
    faults = [Response(429, headers={"Retry-After": "7"}), Response(503), requests.Timeout()]
    api_client = client(FakeApi(pages=1, faults=faults))
    extract(LocalStore(tmp_path), api_client, START, END, "run-1")
    assert api_client.stats == {"requests": 4, "http_429": 1, "http_5xx": 1, "timeouts": 1}
    assert max(api_client.slept) >= 7


def test_does_not_retry_bad_token(tmp_path):
    api = FakeApi(faults=[Response(401)])
    with pytest.raises(ExtractionError, match="not retryable"):
        extract(LocalStore(tmp_path), client(api), START, END, "run-1")
    assert api.calls == 1


def test_retries_are_bounded_and_publish_nothing(tmp_path):
    store, api = LocalStore(tmp_path), FakeApi(faults=[Response(500)] * 10)
    with pytest.raises(ExtractionError, match="gave up after 3"):
        extract(store, client(api, max_attempts=3), START, END, "run-1")
    assert api.calls == 3
    assert published_orders(store) is None


def test_backoff_grows_and_is_capped():
    class Upper:
        def uniform(self, low, high):
            return high

    assert [backoff_delay(n, None, SETTINGS, Upper()) for n in (1, 2, 3, 10)] == [1, 2, 4, 30]


def test_kill_after_page_50_then_rerun_matches_a_clean_run(tmp_path):
    class Killed(BaseException):
        pass

    def kill():
        raise Killed

    store, clean = LocalStore(tmp_path / "killed"), LocalStore(tmp_path / "clean")
    with pytest.raises(Killed):
        extract(store, client(FakeApi(), fail_after_page=50), START, END, "run-1", crash=kill)
    assert published_orders(store) is None  # the partial run is invisible

    extract(store, client(FakeApi()), START, END, "run-1")
    extract(clean, client(FakeApi()), START, END, "clean")
    assert published_orders(store) == published_orders(clean)


def test_rerun_of_a_published_window_calls_nothing(tmp_path):
    store = LocalStore(tmp_path)
    first = extract(store, client(FakeApi(pages=2)), START, END, "run-1")
    api = FakeApi(pages=2)
    assert extract(store, client(api), START, END, "run-2") == first
    assert api.calls == 0


def test_only_one_run_may_hold_a_window(tmp_path):
    store, now = LocalStore(tmp_path), [1000.0]
    lock = f"{window_path(START, END)}/_LOCK"
    Lease(store, lock, "run-1", clock=lambda: now[0]).acquire()
    with pytest.raises(LeaseHeld):
        Lease(store, lock, "run-2", clock=lambda: now[0]).acquire()
    now[0] += 121  # the first run died and its lease expired
    Lease(store, lock, "run-2", clock=lambda: now[0]).acquire()


def test_windows_are_contiguous_and_derived_from_the_range():
    windows = split_windows(datetime(2026, 12, 1, 0, 10, tzinfo=timezone.utc), END, 30)
    assert windows[0] == (datetime(2026, 12, 1, 0, 10, tzinfo=timezone.utc), datetime(2026, 12, 1, 0, 30, tzinfo=timezone.utc))
    assert windows[-1][1] == END and len(windows) == 48
    assert all(a[1] == b[0] for a, b in zip(windows, windows[1:]))


def test_rate_limiter_spaces_requests():
    now, waits = [0.0], []

    def sleep(seconds):
        waits.append(seconds)
        now[0] += seconds

    limiter = RateLimiter(2, clock=lambda: now[0], sleep=sleep)
    for _ in range(5):
        limiter.wait()
    assert now[0] == pytest.approx(2.0) and len(waits) == 4
