"""orders-api: a simulated, deliberately unreliable upstream."""

import asyncio
import base64
import hmac
import json
import logging
import os
import sys
import threading
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from pydantic import BaseModel

from services.orders_api.chaos import Chaos, ChaosConfig, RateLimiter
from services.simdata.orders import STATUSES, OrderBook, SimConfig, Snapshot

log = logging.getLogger("orders-api")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        body = {"severity": record.levelname, "message": record.getMessage(), "service": "orders-api"}
        body.update(getattr(record, "fields", {}))
        if record.exc_info:
            body["exception"] = self.formatException(record.exc_info)
        return json.dumps(body)


class Order(BaseModel):
    order_id: str
    customer_id: str
    order_status: Literal["placed", "completed", "cancelled", "refunded"]
    order_total: float
    currency: Literal["USD", "EUR", "GBP", "INR"]
    created_at: datetime
    updated_at: datetime


class OrdersPage(BaseModel):
    data: list[Order]
    next_page_token: str | None


class StatusChange(BaseModel):
    order_status: Literal["placed", "completed", "cancelled", "refunded"]


class Store:
    """Snapshots on a fixed time grid. A page token pins one, so pages never shift mid-run."""

    def __init__(self, cfg: SimConfig, refresh: int, clock=time.time):
        self.book, self.refresh, self.clock = OrderBook(cfg), refresh, clock
        self.overrides: dict[int, tuple[int, int]] = {}
        self._cache: OrderedDict[int, Snapshot] = OrderedDict()
        self._lock = threading.Lock()

    def now(self) -> int:
        return int(self.clock()) // self.refresh * self.refresh

    def at(self, as_of: int) -> Snapshot:
        with self._lock:
            if as_of not in self._cache:
                self._cache[as_of] = self.book.snapshot(as_of, self.overrides)
                while len(self._cache) > 4:
                    self._cache.popitem(last=False)
            self._cache.move_to_end(as_of)
            return self._cache[as_of]

    def change_status(self, index: int, status: str) -> int:
        current = self.at(self.now())
        if not 1 <= index <= len(current):
            raise KeyError(index)
        # Applied at the next grid point so already pinned snapshots stay unchanged.
        applied_at = self.now() + self.refresh
        with self._lock:
            self.overrides[index] = (STATUSES.index(status), applied_at)
        return applied_at


def encode_token(payload: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode()


def decode_token(token: str) -> dict:
    try:
        payload = json.loads(base64.urlsafe_b64decode(token.encode()))
        return {k: int(payload[k]) for k in ("p", "s", "a", "b")}
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(400, "invalid page_token") from exc


def to_epoch(value: datetime) -> int:
    if value.tzinfo is None:
        raise HTTPException(422, "timestamps must include a timezone")
    return int(value.astimezone(UTC).timestamp())


def create_app(sim: SimConfig, chaos_config: ChaosConfig, api_tokens: list[str], admin_token: str,
               refresh: int = 30, clock=time.time, limiter: RateLimiter | None = None) -> FastAPI:
    if not api_tokens or not all(api_tokens) or not admin_token:
        raise ValueError("API and admin tokens must be configured")
    store, chaos, limiter = Store(sim, refresh, clock), Chaos(chaos_config), limiter or RateLimiter()

    async def keep_current() -> None:
        """Advances the dataset: new orders appear and existing ones change status."""
        while True:
            try:
                await asyncio.to_thread(lambda: store.at(store.now()))
            except Exception:
                log.exception("snapshot refresh failed")
            await asyncio.sleep(refresh)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await asyncio.to_thread(lambda: store.at(store.now()))
        task = asyncio.create_task(keep_current())
        yield
        task.cancel()

    app = FastAPI(title="Orders API", version="1.0.0", lifespan=lifespan)
    app.state.store, app.state.chaos = store, chaos

    @app.middleware("http")
    async def access_log(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        log.info("request", extra={"fields": {
            "path": request.url.path, "status": response.status_code,
            "run_id": request.headers.get("x-run-id"),
            "latency_ms": round((time.perf_counter() - started) * 1000, 1)}})
        return response

    def bearer(authorization: Annotated[str | None, Header()] = None) -> str:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "missing bearer token", {"WWW-Authenticate": "Bearer"})
        return token

    def client(token: Annotated[str, Depends(bearer)]) -> str:
        if not any(hmac.compare_digest(token.encode(), t.encode()) for t in api_tokens):
            raise HTTPException(401, "invalid token", {"WWW-Authenticate": "Bearer"})
        return token

    def admin(token: Annotated[str, Depends(bearer)]) -> None:
        if not hmac.compare_digest(token.encode(), admin_token.encode()):
            raise HTTPException(401, "invalid token", {"WWW-Authenticate": "Bearer"})

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/v1/orders", response_model=OrdersPage)
    async def list_orders(
        token: Annotated[str, Depends(client)],
        updated_after: datetime,
        updated_before: datetime,
        page_size: Annotated[int, Query(ge=1, le=1000)] = 500,
        page_token: str | None = None,
    ):
        """Orders with updated_after <= updated_at < updated_before, oldest first."""
        if not limiter.allow(token):
            raise HTTPException(429, "rate limit exceeded", {"Retry-After": "1"})
        outcome = chaos.outcome()
        if outcome == "429":
            raise HTTPException(429, "too many requests", {"Retry-After": str(chaos.config.retry_after_seconds)})
        if outcome in ("500", "503"):
            raise HTTPException(int(outcome), "simulated upstream failure")
        if outcome == "slow":
            await asyncio.sleep(chaos.config.slow_seconds)

        after, before = to_epoch(updated_after), to_epoch(updated_before)
        if after >= before:
            raise HTTPException(422, "updated_after must be earlier than updated_before")
        position, as_of = 0, store.now()
        if page_token:
            t = decode_token(page_token)
            if (t["a"], t["b"]) != (after, before) or t["p"] < 0 or not 0 <= t["s"] <= as_of:
                raise HTTPException(400, "page_token does not match this query")
            position, as_of = t["p"], t["s"]
        snap = await asyncio.to_thread(store.at, as_of)
        lo, hi = snap.window(after, before)
        begin = min(lo + position, hi)
        end = min(begin + page_size, hi)
        data = [snap.record(i) for i in range(begin, end)]
        if data and position and chaos.duplicate():
            data.insert(0, snap.record(begin - 1))
        more = encode_token({"p": end - lo, "s": as_of, "a": after, "b": before}) if end < hi else None
        return {"data": data, "next_page_token": more}

    @app.get("/admin/chaos", dependencies=[Depends(admin)])
    def get_chaos() -> ChaosConfig:
        return chaos.config

    @app.put("/admin/chaos", dependencies=[Depends(admin)])
    def put_chaos(config: ChaosConfig) -> ChaosConfig:
        chaos.configure(config)
        return config

    @app.post("/admin/orders/{order_id}/status", dependencies=[Depends(admin)])
    def change_status(order_id: str, change: StatusChange) -> dict:
        prefix, _, number = order_id.partition("-")
        try:
            if prefix != "ORD":
                raise KeyError(order_id)
            applied_at = store.change_status(int(number), change.order_status)
        except (KeyError, ValueError) as exc:
            raise HTTPException(404, "unknown order") from exc
        return {"order_id": order_id, "order_status": change.order_status,
                "effective_at": datetime.fromtimestamp(applied_at, UTC)}

    return app


def from_env() -> FastAPI:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    log.handlers, log.propagate = [handler], False
    log.setLevel(os.getenv("LOG_LEVEL", "INFO"))
    sim = SimConfig(seed=int(os.getenv("SIM_SEED", "42")),
                    start=date.fromisoformat(os.environ["SIM_START_DATE"]),
                    orders_per_day=int(os.getenv("SIM_ORDERS_PER_DAY", "17000")))
    return create_app(sim, ChaosConfig.model_validate_json(os.getenv("CHAOS_CONFIG", "{}")),
                      os.environ["API_TOKENS"].split(","), os.environ["ADMIN_TOKEN"])
