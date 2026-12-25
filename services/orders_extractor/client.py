"""HTTP client with a rate limiter and bounded, jittered retries."""

from __future__ import annotations

import logging
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

log = logging.getLogger("orders-extractor")
RETRYABLE = frozenset({429, 500, 502, 503, 504})


class ApiError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 10
    base_seconds: float = 1.0
    cap_seconds: float = 60.0
    max_retry_after: float = 300.0


@dataclass
class Pacer:
    """Spaces every request, retries included, at least 1/rate seconds apart."""

    rate: float
    clock: callable = time.monotonic
    sleep: callable = time.sleep
    _next: float = field(default=float("-inf"), init=False)

    def wait(self) -> None:
        delay = self._next - self.clock()
        if delay > 0:
            self.sleep(delay)
        self._next = self.clock() + 1 / self.rate


def retry_after_seconds(value: str | None, now: datetime | None = None) -> float:
    if not value:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, (parsedate_to_datetime(value) - (now or datetime.now(UTC))).total_seconds())
    except (ValueError, TypeError):
        return 0.0


class OrdersClient:
    def __init__(self, http: httpx.Client, token: str, pacer: Pacer, policy: RetryPolicy | None = None,
                 run_id: str = "", sleep=time.sleep, rng: random.Random | None = None):
        self.http, self.pacer, self.policy, self.sleep = http, pacer, policy or RetryPolicy(), sleep
        self.rng = rng or random.Random()
        self.headers = {"Authorization": f"Bearer {token}", "X-Run-Id": run_id}
        self.stats: Counter = Counter()

    def get_page(self, params: dict) -> bytes:
        p = self.policy
        for attempt in range(1, p.max_attempts + 1):
            self.pacer.wait()
            self.stats["requests"] += 1
            status, wait = None, 0.0
            try:
                response = self.http.get("/v1/orders", params=params, headers=self.headers)
                status = response.status_code
                if status == 200:
                    return response.content
                reason = f"HTTP {status}"
                if status not in RETRYABLE:
                    raise ApiError(f"{reason} is not retryable", status)
                wait = retry_after_seconds(response.headers.get("retry-after"))
            except httpx.TransportError as exc:  # timeouts and connection failures; GET is safe to repeat
                reason = type(exc).__name__
            self.stats["http_429" if status == 429 else "http_5xx" if status else "transport_error"] += 1
            if wait > p.max_retry_after:
                raise ApiError(f"{reason}: Retry-After of {wait:.0f}s exceeds the limit", status)
            if attempt == p.max_attempts:
                raise ApiError(f"{reason}: gave up after {attempt} attempts", status)
            delay = wait + self.rng.uniform(0, min(p.cap_seconds, p.base_seconds * 2 ** (attempt - 1)))
            log.warning("retrying", extra={"fields": {"reason": reason, "attempt": attempt, "delay_s": round(delay, 2)}})
            self.sleep(delay)
        raise AssertionError("unreachable")
