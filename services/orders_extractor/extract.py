"""Extracts one window of orders into immutable raw pages, then publishes it.

raw/orders/dt=2026-12-01/window=20261201T000000Z_20261201T010000Z/
    attempt=1/page-00001.json ...   raw responses, each written once
    attempt=1/_manifest.json        page list with checksums
    _SUCCESS                        written last; names the attempt readers must use

Page tokens pin the API to one snapshot and pages are create-only. A rerun therefore
continues the same chain, and two concurrent runs can never mix their pages.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from services.orders_extractor.client import ApiError, OrdersClient
from services.orders_extractor.storage import AlreadyExists, Store

log = logging.getLogger("orders-extractor")


class ExtractionError(Exception):
    pass


class ConcurrentRun(ExtractionError):
    pass


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime

    def __post_init__(self):
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("window bounds must include a timezone")
        if self.start >= self.end:
            raise ValueError("window start must be before its end")

    @classmethod
    def for_logical_date(cls, logical_date: datetime, length: timedelta = timedelta(hours=1)) -> Window:
        """The interval that begins at the Airflow logical date."""
        return cls(logical_date, logical_date + length)

    @property
    def id(self) -> str:
        return "_".join(f"{t.astimezone(UTC):%Y%m%dT%H%M%SZ}" for t in (self.start, self.end))

    @property
    def prefix(self) -> str:
        return f"raw/orders/dt={self.start.astimezone(UTC):%Y-%m-%d}/window={self.id}"


def parse_page(body: bytes) -> tuple[int, str | None]:
    try:
        page = json.loads(body)
        rows, token = page["data"], page["next_page_token"]
    except (ValueError, KeyError, TypeError) as exc:
        raise ExtractionError("response is not a valid orders page") from exc
    if not isinstance(rows, list) or not (token is None or isinstance(token, str) and token):
        raise ExtractionError("response is not a valid orders page")
    return len(rows), token


def page_name(number: int) -> str:
    return f"page-{number:05d}.json"


def encode(value: dict) -> bytes:
    return json.dumps(value, indent=1, sort_keys=True).encode()


class Extractor:
    def __init__(self, store: Store, client: OrdersClient, page_size: int = 500, max_pages: int = 50_000,
                 after_page: Callable[[int], None] = lambda _: None):
        self.store, self.client, self.page_size = store, client, page_size
        self.max_pages, self.after_page = max_pages, after_page

    def run(self, window: Window, run_id: str, force: bool = False) -> dict:
        marker = self.store.read(f"{window.prefix}/_SUCCESS")
        published = json.loads(marker)["attempt"] if marker else 0
        if published and not force:
            log.info("already published", extra={"fields": {"window": window.id}})
            return json.loads(self.store.read(f"{window.prefix}/attempt={published}/_manifest.json"))

        latest = max([published, *self._attempts(window)])
        attempt = latest if latest > published else published + 1
        try:
            manifest = self._extract(window, attempt, run_id)
        except ApiError as exc:
            if exc.status != 400 or not self._pages(window, attempt):
                raise
            log.warning("saved page token rejected; starting a clean attempt")
            attempt += 1
            manifest = self._extract(window, attempt, run_id)

        pointer = encode({"attempt": attempt, "rows": manifest["rows"], "pages": len(manifest["pages"])})
        if force:
            self.store.replace(f"{window.prefix}/_SUCCESS", pointer)
        else:
            self._create(f"{window.prefix}/_SUCCESS", pointer)
        log.info("published", extra={"fields": {
            "window": window.id, "attempt": attempt, "rows": manifest["rows"],
            "pages": len(manifest["pages"]), **self.client.stats}})
        return manifest

    def _attempts(self, window: Window) -> set[int]:
        found = (re.search(r"/attempt=(\d+)/", p) for p in self.store.list(f"{window.prefix}/attempt="))
        return {int(m[1]) for m in found if m}

    def _pages(self, window: Window, attempt: int) -> list[str]:
        return self.store.list(f"{window.prefix}/attempt={attempt}/page-")

    def _create(self, path: str, body: bytes) -> None:
        try:
            self.store.create(path, body)
        except AlreadyExists as exc:
            # An upload whose response was lost is retried, and then finds its own object.
            if self.store.read(path) != body:
                raise ConcurrentRun(f"{path} was written by another run") from exc

    def _extract(self, window: Window, attempt: int, run_id: str) -> dict:
        folder = f"{window.prefix}/attempt={attempt}"
        existing = self._pages(window, attempt)
        if existing != [f"{folder}/{page_name(i + 1)}" for i in range(len(existing))]:
            raise ExtractionError(f"{folder} has a gap in its pages")

        pages, token = [], None

        def record(name: str, body: bytes) -> str | None:
            rows, following = parse_page(body)
            if following and following == token:
                raise ExtractionError("the API returned the same page token twice")
            pages.append({"name": name, "rows": rows, "sha256": hashlib.sha256(body).hexdigest()})
            return following

        for path in existing:
            token = record(path.rsplit("/", 1)[1], self.store.read(path))
        if existing:
            log.info("resuming", extra={"fields": {"window": window.id, "pages_done": len(existing)}})

        params = {"updated_after": window.start.isoformat(), "updated_before": window.end.isoformat(),
                  "page_size": self.page_size}
        while token or not pages:
            if len(pages) >= self.max_pages:
                raise ExtractionError(f"more than {self.max_pages} pages")
            body = self.client.get_page({**params, **({"page_token": token} if token else {})})
            name = page_name(len(pages) + 1)
            following = record(name, body)
            self._create(f"{folder}/{name}", body)
            token = following
            self.after_page(len(pages))

        manifest = {"source": "orders-api", "run_id": run_id, "attempt": attempt,
                    "window_start": window.start.isoformat(), "window_end": window.end.isoformat(),
                    "rows": sum(p["rows"] for p in pages), "pages": pages}
        saved = self.store.read(f"{folder}/_manifest.json")
        if saved:  # stopped between writing the manifest and publishing
            manifest = json.loads(saved)
            if manifest["pages"] != pages:
                raise ExtractionError(f"{folder}/_manifest.json does not match its pages")
        else:
            self._create(f"{folder}/_manifest.json", encode(manifest))
        return manifest
