"""Deterministic order history shared by orders-api and file-generator.

Every order and its whole lifecycle is a pure function of (seed, day), so the API and
the item files always agree, and any point in time can be rebuilt after a cold start.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache

import numpy as np

STATUSES = ("placed", "completed", "cancelled", "refunded")
CURRENCIES = ("USD", "EUR", "GBP", "INR")
PLACED, COMPLETED, CANCELLED, REFUNDED = range(4)
NEVER = np.iinfo(np.int64).max
DAY = 86_400
MAX_UPDATE_AGE = 30 * DAY
MARKETPLACE_CUSTOMER = 0
ORDER_COLUMNS = ("customer", "currency", "created", "second_at", "second_status", "refunded_at", "total_cents")


@dataclass(frozen=True)
class SimConfig:
    seed: int = 42
    start: date = date(2026, 11, 1)
    orders_per_day: int = 17_000
    customers: int = 200_000
    products: int = 5_000
    new_customers_per_day: int = 200
    new_products_per_day: int = 5
    marketplace_share: float = 0.05
    mismatch_rate: float = 0.005

    def customers_on(self, offset: int) -> int:
        return self.customers + offset * self.new_customers_per_day

    def products_on(self, offset: int) -> int:
        return self.products + offset * self.new_products_per_day


@dataclass(frozen=True)
class DayOrders:
    first_index: int
    customer: np.ndarray
    currency: np.ndarray
    created: np.ndarray
    second_at: np.ndarray  # completion or cancellation time
    second_status: np.ndarray
    refunded_at: np.ndarray
    total_cents: np.ndarray
    item_order: np.ndarray  # position of the parent order within the day
    item_line: np.ndarray
    item_product: np.ndarray
    item_quantity: np.ndarray
    item_price_cents: np.ndarray


def epoch(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())


@lru_cache(maxsize=2)
def launch_prices(seed: int) -> np.ndarray:
    """Launch list price in cents for every product number that can ever exist."""
    return np.random.default_rng([seed, 0, 1]).integers(199, 50_000, 100_000)


def generate_day(cfg: SimConfig, day: date) -> DayOrders:
    offset = (day - cfg.start).days
    if offset < 0:
        raise ValueError(f"{day} is before the start of the dataset ({cfg.start})")
    rng = np.random.default_rng([cfg.seed, offset])
    n = cfg.orders_per_day

    created = epoch(day) + np.sort(rng.integers(0, DAY, n))
    customer = rng.integers(1, cfg.customers_on(offset), n)
    customer[rng.random(n) < cfg.marketplace_share] = MARKETPLACE_CUSTOMER
    currency = rng.choice(4, n, p=[0.55, 0.20, 0.15, 0.10])

    fate = rng.random(n)  # 6% stay placed, 8% are cancelled, the rest complete
    second_at = created + rng.integers(5 * 60, 2 * DAY, n)
    second_at[fate < 0.06] = NEVER
    second_status = np.where(fate < 0.14, CANCELLED, COMPLETED)
    refunded = (fate >= 0.14) & (rng.random(n) < 0.06)
    refunded_at = np.full(n, NEVER, dtype=np.int64)
    span = created[refunded] + MAX_UPDATE_AGE - second_at[refunded]
    refunded_at[refunded] = second_at[refunded] + 1 + (rng.random(refunded.sum()) * (span - 1)).astype(np.int64)

    lines = rng.integers(1, 5, n)
    item_order = np.repeat(np.arange(n), lines)
    item_line = np.arange(len(item_order)) - np.repeat(np.cumsum(lines) - lines, lines) + 1
    item_product = rng.integers(1, cfg.products_on(offset) + 1, len(item_order))
    item_quantity = rng.integers(1, 6, len(item_order))
    item_price = launch_prices(cfg.seed)[item_product] * rng.integers(80, 101, len(item_order)) // 100
    total = np.bincount(item_order, weights=item_quantity * item_price, minlength=n).astype(np.int64)
    wrong = rng.random(n) < cfg.mismatch_rate
    total[wrong] += rng.integers(100, 5_000, wrong.sum())

    return DayOrders(
        offset * n + 1, customer, currency, created, second_at, second_status,
        refunded_at, total, item_order, item_line, item_product, item_quantity, item_price,
    )


class OrderBook:
    """Current state of every order as of a given instant."""

    def __init__(self, cfg: SimConfig):
        self.cfg = cfg
        self._days: list[dict[str, np.ndarray]] = []
        self._cols: dict[str, np.ndarray] = {}

    def _extend(self, as_of: int) -> None:
        needed = (as_of - epoch(self.cfg.start)) // DAY + 1
        if needed <= len(self._days):
            return
        for i in range(len(self._days), needed):
            day = generate_day(self.cfg, self.cfg.start + timedelta(days=i))
            self._days.append({k: getattr(day, k) for k in ORDER_COLUMNS})
        self._cols = {k: np.concatenate([d[k] for d in self._days]) for k in ORDER_COLUMNS}

    def snapshot(self, as_of: int, overrides: dict[int, tuple[int, int]] | None = None) -> Snapshot:
        """overrides maps order index -> (status, applied_at)."""
        self._extend(as_of)
        c = self._cols
        n = int(np.searchsorted(c["created"], as_of, side="right"))
        updated = c["created"][:n].copy()
        status = np.zeros(n, dtype=np.int8)
        for at, new in ((c["second_at"][:n], c["second_status"][:n]), (c["refunded_at"][:n], REFUNDED)):
            hit = at <= as_of
            updated[hit] = at[hit]
            status[hit] = new[hit] if isinstance(new, np.ndarray) else new
        for index, (new_status, applied_at) in (overrides or {}).items():
            if 1 <= index <= n and updated[index - 1] <= applied_at <= as_of:
                status[index - 1], updated[index - 1] = new_status, applied_at
        order = np.argsort(updated, kind="stable")
        return Snapshot(as_of, c, updated, status, order, updated[order])


@dataclass(frozen=True)
class Snapshot:
    as_of: int
    cols: dict[str, np.ndarray]
    updated: np.ndarray
    status: np.ndarray
    order: np.ndarray
    sorted_updated: np.ndarray

    def __len__(self) -> int:
        return len(self.updated)

    def window(self, after: int, before: int) -> tuple[int, int]:
        """Positions of records with after <= updated_at < before."""
        lo, hi = np.searchsorted(self.sorted_updated, [after, before], side="left")
        return int(lo), int(hi)

    def record(self, position: int) -> dict:
        i = int(self.order[position])
        return {
            "order_id": f"ORD-{i + 1}",
            "customer_id": f"CUST-{int(self.cols['customer'][i])}",
            "order_status": STATUSES[self.status[i]],
            "order_total": int(self.cols["total_cents"][i]) / 100,
            "currency": CURRENCIES[self.cols["currency"][i]],
            "created_at": iso(int(self.cols["created"][i])),
            "updated_at": iso(int(self.updated[i])),
        }


def iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
