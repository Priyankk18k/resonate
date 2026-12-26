"""A small local data lake filled by the real generators and processed by the real Spark job."""

import hashlib
import json
from datetime import UTC, date, datetime, timedelta

from services.common.storage import LocalStore
from services.file_generator.files import FileChaos
from services.file_generator.main import Delivery, render
from services.orders_extractor.extract import Window
from services.simdata.orders import DAY, OrderBook, SimConfig, epoch
from spark.batches import mark_published
from spark.process import Job

CFG = SimConfig(start=date(2026, 11, 1), orders_per_day=60, customers=400, products=40, new_customers_per_day=20,
                new_products_per_day=5)
CHAOS = FileChaos(malformed_rate=0, missing_item_rate=0.02, orphan_item_rate=0.01, early_item_rate=0.5)
KEY = b"k" * 32
D1 = date(2026, 11, 6)
DAYS = [D1 + timedelta(n) for n in range(4)]


class Lake:
    def __init__(self, root, spark):
        self.root, self.spark, self.raw = root, spark, LocalStore(root / "raw")

    def orders(self, day, hours=24):
        start = datetime(day.year, day.month, day.day, tzinfo=UTC)
        w = Window(start, start + timedelta(hours=hours))
        snap = OrderBook(CFG).snapshot(epoch(day) + hours * 3600)
        rows = [snap.record(i) for i in range(*snap.window(epoch(day), epoch(day) + hours * 3600))]
        pages = [rows[:50], rows[49:]]  # the API may repeat a record on the next page
        for n, page in enumerate(pages, 1):
            self.raw.replace(f"{w.prefix}/attempt=1/page-{n:05d}.json", json.dumps({"data": page}).encode())
        self.raw.replace(f"{w.prefix}/_SUCCESS", json.dumps({"attempt": 1, "pages": 2}).encode())

    def file(self, source, day, chaos=CHAOS, kind="original", late=0):
        d = Delivery(source, day, epoch(day) + DAY + 7200 + late, kind)
        body, path = render(CFG, chaos, d), d.path.replace("landing/", "raw/")
        self.raw.replace(f"{path}/{d.filename}", body)
        self.raw.replace(f"{path}/_SUCCESS", json.dumps({"file": d.filename, "sha256": hashlib.sha256(body).hexdigest()}).encode())

    def day(self, day):
        self.orders(day)
        for source in ("order_items", "customers", "fx_rates", *(["products"] if day.weekday() == 6 else [])):
            self.file(source, day)

    def job(self, run_id, **kw):
        """A new job. Earlier finished runs count as published."""
        store = LocalStore(self.root / "processed")
        for p in store.list("runs/"):
            mark_published(store, p.removeprefix("runs/").removesuffix(".json"))
        paths = (str(self.root / n) for n in ("raw", "processed", "vault", "quarantine"))
        return Job(self.spark, *paths, KEY, run_id, **kw)

    def table(self, name):
        """What a loader ends up with after applying every run in order."""
        out = {}
        for p in sorted((self.root / "processed/runs").glob("*.json")):
            m = json.loads(p.read_text())
            out = {k: r for k, r in out.items() if str(r["order_date"]) not in m["order_dates"]}
            if m["outputs"]:
                df = self.spark.read.parquet(m["outputs"][name])
                keys = ["order_id", *(["item_id"] if name == "order_lines" else [])]
                out |= {tuple(r[k] for k in keys): {k: v for k, v in r.asDict().items() if k != "run_id"}
                        for r in df.collect()}
        return out
