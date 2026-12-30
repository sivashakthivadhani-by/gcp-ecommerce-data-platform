"""In-memory view of all orders, answering "what had changed in this window, as of now"."""

from __future__ import annotations

from functools import lru_cache

import numpy as np

from shopsim import generator as gen


class OrderStore:
    def __init__(self, cfg: gen.SimConfig):
        self.cfg = cfg
        days = [gen.orders_for_day(cfg, d) for d in range(cfg.days)]
        for name in ("created", "t1", "s1", "t2", "s2", "customer", "currency", "total"):
            setattr(self, name, np.concatenate([getattr(d, name) for d in days]))
        gen.orders_for_day.cache_clear()
        # Manual status changes made through the admin API: position -> (status, epoch).
        self.overrides: dict[int, tuple[int, int]] = {}

    def position(self, order_id: str) -> int:
        try:
            _, day, sequence = order_id.split("-")
            position = int(day) * self.cfg.orders_per_day + int(sequence)
        except ValueError as exc:
            raise KeyError(order_id) from exc
        valid = 0 <= position < len(self.created) and gen.order_id(*self._split(position)) == order_id
        if not valid:
            raise KeyError(order_id)
        return position

    def _split(self, position: int) -> tuple[int, int]:
        return divmod(position, self.cfg.orders_per_day)

    def set_status(self, order_id: str, status: str, at: int) -> None:
        self.overrides[self.position(order_id)] = (gen.STATUSES.index(status), at)
        self.window.cache_clear()

    def _state(self, as_of: int) -> tuple[np.ndarray, np.ndarray]:
        """Status and updated_at of every order as they were at `as_of`."""
        status = np.full(len(self.created), gen.PLACED, dtype=np.int8)
        updated = self.created.copy()
        for t, s in ((self.t1, self.s1), (self.t2, self.s2)):
            reached = t <= as_of
            status[reached] = s[reached]
            updated[reached] = t[reached]
        for position, (new_status, at) in self.overrides.items():
            if at <= as_of:
                status[position] = new_status
                updated[position] = at
        return status, updated

    @lru_cache(maxsize=16)
    def window(self, after: int, before: int, as_of: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Orders with after <= updated_at < before, sorted by updated_at then id.

        `as_of` is fixed for one paginated read, so pages never shift underneath it.
        """
        status, updated = self._state(as_of)
        match = np.flatnonzero((self.created <= as_of) & (updated >= after) & (updated < before))
        match = match[np.argsort(updated[match], kind="stable")]
        return match, status[match], updated[match]

    def record(self, position: int, status: int, updated: int) -> dict:
        return {
            "order_id": gen.order_id(*self._split(position)),
            "customer_id": gen.customer_id(int(self.customer[position])),
            "order_status": gen.STATUSES[status],
            "order_total": float(self.total[position]),
            "currency": gen.CURRENCIES[self.currency[position]],
            "created_at": iso(self.created[position]),
            "updated_at": iso(updated),
        }


def iso(epoch: int) -> str:
    return str(np.datetime64(int(epoch), "s")) + "Z"
