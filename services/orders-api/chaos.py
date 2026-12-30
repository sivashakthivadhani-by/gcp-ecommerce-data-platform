"""Configurable misbehaviour of the simulated upstream API."""

from __future__ import annotations

import hashlib
import os
import random
import threading
import time
from collections import defaultdict, deque

from pydantic import BaseModel, Field


class ChaosConfig(BaseModel):
    enabled: bool = True
    seed: int = 7
    rate_429: float = Field(0.10, ge=0, le=1)
    rate_5xx: float = Field(0.03, ge=0, le=1)
    rate_slow: float = Field(0.005, ge=0, le=1)
    slow_seconds: float = Field(35, ge=0, le=55)
    rate_duplicate: float = Field(0.02, ge=0, le=1)
    hard_limit_rps: int = Field(5, ge=1)

    @classmethod
    def from_env(cls) -> "ChaosConfig":
        values = {}
        for name in cls.model_fields:
            raw = os.getenv(f"CHAOS_{name.upper()}")
            if raw is not None:
                values[name] = raw
        return cls(**values)


class Chaos:
    def __init__(self, config: ChaosConfig):
        self._lock = threading.Lock()
        self._calls: dict[str, deque] = defaultdict(deque)
        self.apply(config)

    def apply(self, config: ChaosConfig) -> None:
        self.config = config
        self._random = random.Random(config.seed)

    def over_hard_limit(self, token: str) -> bool:
        """Sliding one-second window per token. Always on, even with chaos off."""
        now = time.monotonic()
        with self._lock:
            calls = self._calls[token]
            while calls and now - calls[0] >= 1.0:
                calls.popleft()
            if len(calls) >= self.config.hard_limit_rps:
                return True
            calls.append(now)
            return False

    def next_fault(self) -> str | None:
        """One of "429", "500", "503", "slow" or None for this call."""
        if not self.config.enabled:
            return None
        c = self.config
        with self._lock:
            roll = self._random.random()
            if roll < c.rate_429:
                return "429"
            if roll < c.rate_429 + c.rate_5xx:
                return self._random.choice(["500", "503"])
            if roll < c.rate_429 + c.rate_5xx + c.rate_slow:
                return "slow"
        return None

    def duplicates_previous(self, window: str, offset: int) -> bool:
        """Whether a page repeats the last record of the page before it.

        Derived from the window and offset, so a rerun sees the same pages.
        """
        if not self.config.enabled or offset == 0:
            return False
        digest = hashlib.sha256(f"{self.config.seed}:{window}:{offset}".encode()).digest()
        return int.from_bytes(digest[:4], "big") / 2**32 < self.config.rate_duplicate
