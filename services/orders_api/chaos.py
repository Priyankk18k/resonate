"""Configurable, seeded misbehaviour."""

from __future__ import annotations

import random
import threading
import time
from collections import defaultdict, deque

from pydantic import BaseModel, ConfigDict, Field


class ChaosConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    seed: int = 7
    rate_429: float = Field(0.10, ge=0, le=1)
    rate_5xx: float = Field(0.03, ge=0, le=1)
    rate_slow: float = Field(0.002, ge=0, le=1)
    slow_seconds: float = Field(35, ge=0, le=300)
    rate_duplicate: float = Field(0.10, ge=0, le=1)
    retry_after_seconds: int = Field(2, ge=1, le=120)


class Chaos:
    def __init__(self, config: ChaosConfig):
        self.configure(config)

    def configure(self, config: ChaosConfig) -> None:
        self.config = config
        self._rng = random.Random(config.seed)

    def outcome(self) -> str:
        c = self.config
        if not c.enabled:
            return "ok"
        roll = self._rng.random()
        for name, rate in (("429", c.rate_429), ("5xx", c.rate_5xx), ("slow", c.rate_slow)):
            if roll < rate:
                return self._rng.choice(("500", "503")) if name == "5xx" else name
            roll -= rate
        return "ok"

    def duplicate(self) -> bool:
        return self.config.enabled and self._rng.random() < self.config.rate_duplicate


class RateLimiter:
    """Hard sliding-window limit per token. Correct only with a single instance."""

    def __init__(self, limit: int = 5, window: float = 1.0, clock=time.monotonic):
        self.limit, self.window, self.clock = limit, window, clock
        self._hits: dict[str, deque] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        with self._lock:
            now, hits = self.clock(), self._hits[key]
            while hits and now - hits[0] >= self.window:
                hits.popleft()
            if len(hits) >= self.limit:
                return False
            hits.append(now)
            return True
