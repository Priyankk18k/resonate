"""Finds published raw batches and remembers which ones have been processed.

A batch is one orders window or one delivered file. state/<source>/<batch>.json is written only after the
batch has been cleaned completely, so readers never see half a batch.
"""

import csv
import json
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date

from services.common.storage import Store

MARKER = re.compile(r"raw/(?P<source>\w+)/dt=(?P<dt>[\d-]+)/(?P<kind>window|delivery)=(?P<id>\w+)/_SUCCESS$")
FILES = ("order_items", "customers", "products", "fx_rates")


@dataclass
class Batch:
    source: str
    id: str
    dt: date
    version: str
    files: list[str] = field(repr=False)


def parallel(function, values) -> list:
    with ThreadPoolExecutor(32) as pool:
        return list(pool.map(function, values))


def discover(raw: Store, sources, first: date | None = None, last: date | None = None) -> list[Batch]:
    paths = raw.list("raw/")
    folders: dict[str, list[str]] = {}
    for p in paths:
        folders.setdefault(p.rsplit("/", 1)[0], []).append(p)
    found = []
    for p in paths:
        if m := MARKER.match(p):
            dt = date.fromisoformat(m["dt"])
            if m["source"] in sources and (not first or dt >= first) and (not last or dt <= last):
                found.append((p, m, dt))

    def build(entry) -> Batch:
        path, m, dt = entry
        folder, marker = path.rsplit("/", 1)[0], json.loads(raw.read(path))
        if m["kind"] == "window":
            folder = f"{folder}/attempt={marker['attempt']}"
            files = [f for f in folders[folder] if "/page-" in f]
            if len(files) != marker["pages"]:
                raise RuntimeError(f"{folder} has {len(files)} pages, expected {marker['pages']}")
            return Batch(m["source"], m["id"], dt, str(marker["attempt"]), files)
        return Batch(m["source"], f"{dt}_{m['id']}", dt, marker["sha256"], [f"{folder}/{marker['file']}"])

    return sorted(parallel(build, found), key=lambda b: (b.source, b.id))


def columns(raw: Store, batch: Batch) -> list[str] | None:
    """The column names actually present, or None when the batch has no rows."""
    if batch.source == "orders":
        rows = json.loads(raw.read(batch.files[0]))["data"]
        return sorted({c for r in rows for c in r}) or None
    if batch.source == "fx_rates":
        return sorted(json.loads(raw.read(batch.files[0])))
    header = raw.head(batch.files[0]).decode("utf-8-sig", errors="replace").split("\n", 1)[0]
    return next(csv.reader([header.rstrip("\r")]))


class State:
    def __init__(self, store: Store):
        self.store = store
        self.all: dict[tuple[str, str], dict] = {}
        for s in parallel(lambda p: json.loads(store.read(p)), store.list("state/")):
            self.all[s["source"], s["batch"]] = s
        self.published = {p.removeprefix("published/") for p in store.list("published/")}

    def save(self, entry: dict) -> None:
        self.store.replace(f"state/{entry['source']}/{entry['batch']}.json", json.dumps(entry).encode())
        self.all[entry["source"], entry["batch"]] = entry

    def of(self, source: str) -> list[dict]:
        return sorted((s for (name, _), s in self.all.items() if name == source), key=lambda s: s["batch"])

    def pending(self) -> list[dict]:
        """Cleaned but not yet in BigQuery, because a run crashed or was stopped by the quality gate."""
        return [s for s in self.all.values() if s["enriched_by"] not in self.published]


def mark_published(store: Store, run_id: str) -> None:
    store.replace(f"published/{run_id}", b"{}")


def has_work(raw: Store, processed: Store, sources=("orders", *FILES)) -> bool:
    """Cheap check, so that no Spark cluster is started for nothing."""
    state = State(processed)
    return bool(state.pending()) or any(
        state.all.get((b.source, b.id), {}).get("version") != b.version for b in discover(raw, sources))
