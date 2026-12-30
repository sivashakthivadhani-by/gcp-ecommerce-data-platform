"""Simulated upstream Orders API."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from pydantic import BaseModel

from chaos import Chaos, ChaosConfig
from platformlib.jsonlog import get_logger
from shopsim import generator as gen
from state import StateRepository
from store import OrderStore

log = get_logger("orders-api")


class Order(BaseModel):
    order_id: str
    customer_id: str
    order_status: Literal["placed", "completed", "cancelled", "refunded"]
    order_total: float
    currency: Literal["USD", "EUR", "GBP", "INR"]
    created_at: str
    updated_at: str


class OrdersPage(BaseModel):
    data: list[Order]
    next_page_token: str | None


class StatusChange(BaseModel):
    order_status: Literal["placed", "completed", "cancelled", "refunded"]


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.token = os.environ["ORDERS_API_TOKEN"]
    app.state.admin_token = os.environ["ORDERS_API_ADMIN_TOKEN"]
    app.state.repository = StateRepository(os.getenv("SOURCE_STATE_BUCKET"))
    saved = app.state.repository.load()

    app.state.store = OrderStore(gen.SimConfig.from_env())
    for order_id, (status, at) in saved.get("overrides", {}).items():
        app.state.store.set_status(order_id, status, at)
    config = ChaosConfig(**saved["chaos"]) if "chaos" in saved else ChaosConfig.from_env()
    app.state.chaos = Chaos(config)
    app.state.saved = saved
    log.info("orders loaded", extra={"fields": {"orders": len(app.state.store.created)}})
    yield


app = FastAPI(title="Orders API", version="1.0.0", lifespan=lifespan)


def bearer(authorization: str | None) -> str:
    scheme, _, token = (authorization or "").partition(" ")
    return token if scheme.lower() == "bearer" else ""


def require_admin(request: Request, authorization: str | None = Header(None)) -> None:
    if not secrets.compare_digest(bearer(authorization).encode(), request.app.state.admin_token.encode()):
        raise HTTPException(401, "invalid admin token")


def fail(status: int, reason: str, retry_after: int | None = None) -> HTTPException:
    log.warning("request rejected", extra={"fields": {"status": status, "reason": reason}})
    headers = {"Retry-After": str(retry_after)} if retry_after else None
    return HTTPException(status, reason, headers=headers)


def encode_token(payload: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()


def decode_token(token: str) -> dict:
    try:
        payload = json.loads(base64.urlsafe_b64decode(token.encode()))
        return {key: int(payload[key]) for key in ("o", "t", "a", "b")}
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(400, "invalid page_token") from exc


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/v1/orders", response_model=OrdersPage)
async def list_orders(
    request: Request,
    updated_after: datetime,
    updated_before: datetime,
    page_size: int = Query(500, ge=1, le=1000),
    page_token: str | None = None,
    authorization: str | None = Header(None),
):
    state = request.app.state
    token = bearer(authorization)
    if not secrets.compare_digest(token.encode(), state.token.encode()):
        raise fail(401, "invalid token")
    if state.chaos.over_hard_limit(token):
        raise fail(429, "hard_limit", retry_after=1)

    fault = state.chaos.next_fault()
    if fault == "429":
        raise fail(429, "chaos_429", retry_after=2)
    if fault in ("500", "503"):
        raise fail(int(fault), "chaos_5xx")
    if fault == "slow":
        log.warning("slow response", extra={"fields": {"seconds": state.chaos.config.slow_seconds}})
        await asyncio.sleep(state.chaos.config.slow_seconds)

    after, before = (
        int((d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp())
        for d in (updated_after, updated_before)
    )
    if after >= before:
        raise HTTPException(400, "updated_after must be earlier than updated_before")

    offset, as_of = 0, int(time.time())
    if page_token:
        cursor = decode_token(page_token)
        if (cursor["a"], cursor["b"]) != (after, before):
            raise HTTPException(400, "page_token belongs to a different window")
        offset, as_of = cursor["o"], cursor["t"]

    positions, statuses, updated = state.store.window(after, before, as_of)
    start = offset - 1 if state.chaos.duplicates_previous(f"{after}-{before}", offset) else offset
    end = offset + page_size
    data = [
        state.store.record(int(p), int(s), int(u))
        for p, s, u in zip(positions[start:end], statuses[start:end], updated[start:end])
    ]
    more = end < len(positions)
    log.info("page served", extra={"fields": {"status": 200, "offset": offset, "records": len(data)}})
    return {
        "data": data,
        "next_page_token": encode_token({"o": end, "t": as_of, "a": after, "b": before}) if more else None,
    }


@app.get("/admin/chaos", dependencies=[Depends(require_admin)])
def get_chaos(request: Request) -> ChaosConfig:
    return request.app.state.chaos.config


@app.put("/admin/chaos", dependencies=[Depends(require_admin)])
def put_chaos(request: Request, config: ChaosConfig) -> ChaosConfig:
    state = request.app.state
    state.chaos.apply(config)
    state.saved["chaos"] = config.model_dump()
    state.repository.save(state.saved)
    log.info("chaos updated", extra={"fields": config.model_dump()})
    return config


@app.post("/admin/orders/{order_id}/status", dependencies=[Depends(require_admin)])
def change_status(request: Request, order_id: str, change: StatusChange) -> dict:
    """Change an order on demand, for example to refund a 20-day-old order."""
    state = request.app.state
    at = int(time.time())
    try:
        state.store.set_status(order_id, change.order_status, at)
    except KeyError as exc:
        raise HTTPException(404, "unknown order") from exc
    state.saved.setdefault("overrides", {})[order_id] = [change.order_status, at]
    state.repository.save(state.saved)
    log.info("order changed", extra={"fields": {"order_id": order_id, "to": change.order_status}})
    return {"order_id": order_id, "order_status": change.order_status, "updated_at_epoch": at}
