"""A self-expiring lock, so that only one run writes a given piece of data."""

from __future__ import annotations

import json
import time

from platformlib.objectstore import ABSENT, PreconditionFailed


class LeaseHeld(Exception):
    """Another run currently owns the lock."""


class Lease:
    def __init__(self, store, name: str, owner: str, ttl_seconds: int = 120, clock=time.time):
        self.store, self.name, self.owner = store, name, owner
        self.ttl, self.clock = ttl_seconds, clock

    def _body(self) -> bytes:
        return json.dumps({"owner": self.owner, "expires_at": self.clock() + self.ttl}).encode()

    def acquire(self) -> None:
        current = self.store.read(self.name)
        generation = ABSENT
        if current is not None:
            data, generation = current
            holder = json.loads(data)
            if holder["owner"] != self.owner and holder["expires_at"] > self.clock():
                raise LeaseHeld(f"{self.name} is held by {holder['owner']}")
        try:
            self.store.write(self.name, self._body(), if_generation_match=generation)
        except PreconditionFailed as exc:
            raise LeaseHeld(f"{self.name} was taken by another run") from exc

    def renew(self) -> None:
        """Extend the lease. Fails if another run took it over after it expired."""
        self.acquire()

    def release(self) -> None:
        current = self.store.read(self.name)
        if current and json.loads(current[0])["owner"] == self.owner:
            self.store.delete(self.name, if_generation_match=current[1])
