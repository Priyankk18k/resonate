import json
from datetime import UTC, date, datetime, timedelta

import pytest

from services.common.contracts import BreakingSchemaChange
from services.common.storage import LocalStore
from services.file_generator.files import FileChaos
from services.file_generator.main import Delivery, render
from services.orders_extractor.extract import Window
from services.simdata.orders import DAY, OrderBook, SimConfig, epoch
from spark.process import Job, TooManyBadRows
from spark.transforms import customer_token

CFG = SimConfig(start=date(2026, 11, 1), orders_per_day=60, customers=150, products=40, new_customers_per_day=20,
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
        self.raw.replace(f"{path}/_SUCCESS", json.dumps({"file": d.filename, "sha256": str(hash(body))}).encode())

    def day(self, day):
        self.orders(day)
        for source in ("order_items", "customers", "fx_rates", *(["products"] if day.weekday() == 6 else [])):
            self.file(source, day)

    def job(self, run_id, **kw):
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


@pytest.fixture
def lake(tmp_path, spark):
    return Lake(tmp_path, spark)


def test_daily_runs_match_one_bulk_run(lake, tmp_path, spark):
    bulk = Lake(tmp_path / "bulk", spark)
    for n, day in enumerate(DAYS):
        lake.day(day)
        lake.job(f"r{n}").run()
        bulk.day(day)
    bulk.job("all").run()
    for name in ("orders", "order_lines"):
        assert lake.table(name) == bulk.table(name)
    facts = lake.table("orders").values()
    assert {"matched", "items_pending", "order_pending"} <= {r["reconciliation_status"] for r in facts}
    assert {r["customer_status"] for r in facts} >= {"known", "inferred"}


def test_no_pii_leaves_the_vault(lake, spark):
    lake.day(DAYS[0])
    lake.job("r1").run()
    vault = spark.read.parquet(f"{lake.root}/vault/customers").collect()
    secrets = {r[c] for r in vault for c in ("customer_id", "name", "email", "phone", "address")}
    assert vault[0]["customer_token"] == customer_token(KEY, vault[0]["customer_id"])
    for path in ("processed/clean/customers", "processed/clean/orders", "processed/enriched/orders"):
        for row in spark.read.parquet(f"{lake.root}/{path}").limit(500).collect():
            assert not secrets & {str(v) for v in row}


def test_rerun_changes_nothing_and_rebuild_from_raw_is_identical(lake):
    for day in DAYS[1:3]:
        lake.day(day)
    lake.job("r1").run()
    before = lake.table("orders")
    assert before and lake.job("r8").run()["order_dates"] == []
    lake.job("r9").run(reprocess=True, rebuild=True)
    assert lake.table("orders") == before


def test_correction_touches_only_its_dates_and_crash_is_recovered(lake, monkeypatch):
    for day in DAYS:
        lake.day(day)
    lake.job("r1").run()
    before = lake.table("order_lines")
    lake.file("order_items", DAYS[0], CHAOS.model_copy(update={"corrected_line_rate": 0.3}), "forced", late=4 * DAY)
    with monkeypatch.context() as m:
        m.setattr(Job, "enrich", lambda *_: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            lake.job("r2").run()
    assert not (lake.root / "processed/runs/r2.json").exists()
    assert lake.job("r2").run()["order_dates"] == [str(DAYS[0]), str(DAYS[1])]
    after = lake.table("order_lines")
    changed = {k for k in before if before[k]["line_total"] != after[k]["line_total"]}
    assert changed and before.keys() == after.keys()


def test_late_snapshot_and_catalog_resolve_inferred_members(lake):
    lake.orders(DAYS[3])
    lake.file("order_items", DAYS[3])
    lake.job("r1").run()
    assert {r["customer_status"] for r in lake.table("orders").values()} <= {"inferred", None}
    assert {r["product_status"] for r in lake.table("order_lines").values()} == {"inferred"}
    lake.file("customers", DAYS[3] + timedelta(6))
    lake.file("products", DAYS[3] + timedelta(6))
    assert str(DAYS[3]) in lake.job("r2").run()["order_dates"]
    assert {r["customer_status"] for r in lake.table("orders").values()} <= {"known", None}
    assert {r["product_status"] for r in lake.table("order_lines").values()} == {"known"}


def test_few_bad_rows_are_quarantined_and_many_stop_the_run(lake, spark):
    lake.file("order_items", DAYS[0], CHAOS.model_copy(update={"malformed_rate": 0.05}))
    with pytest.raises(TooManyBadRows, match="order_items"):
        lake.job("r1").run()
    assert not (lake.root / "processed").exists() and not (lake.root / "quarantine").exists()
    batch = lake.job("r2", max_bad=0.2).run()["batches"][0]
    bad = spark.read.parquet(f"{lake.root}/quarantine/order_items").collect()
    assert 0 < batch["bad"] == len(bad) and all(r["reasons"] for r in bad)


def test_schema_changes(lake, spark):
    lake.file("order_items", DAYS[0], CHAOS.model_copy(update={"rename_unit_price": True}))
    with pytest.raises(BreakingSchemaChange, match="unit_price"):
        lake.job("r1").run()
    assert not (lake.root / "processed").exists()
    lake.file("customers", DAYS[0], CHAOS.model_copy(update={"add_loyalty_tier": True}))
    lake.job("r2").run(sources=["customers"])
    row = spark.read.parquet(f"{lake.root}/processed/clean/customers").first()
    assert row["extra_attributes"]["loyalty_tier"] in {"bronze", "silver", "gold"}


def test_missing_fx_rate_is_filled_in_when_it_arrives(lake):
    lake.orders(DAYS[0])
    lake.job("r1").run()
    assert "missing" in {r["fx_status"] for r in lake.table("orders").values()}
    lake.file("fx_rates", DAYS[0])
    lake.job("r2").run()
    day = [r for r in lake.table("orders").values() if str(r["order_date"]) == str(DAYS[0])]
    assert day and all(r["fx_status"] == "ok" and r["order_total_usd"] for r in day)
