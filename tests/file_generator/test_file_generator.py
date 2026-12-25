import csv
import hashlib
import io
import json
import re
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

import pytest

from services.common import contracts
from services.common.storage import LocalStore
from services.file_generator import files
from services.file_generator.files import FileChaos
from services.file_generator.main import Delivery, deliver, main, plan
from services.simdata.orders import DAY, OrderBook, SimConfig, epoch, generate_day

CFG = SimConfig(start=date(2026, 11, 1), orders_per_day=1000, customers=2000, products=200, new_customers_per_day=50)
CLEAN = FileChaos(late_rate=0, correction_rate=0, malformed_rate=0, early_item_rate=0, missing_item_rate=0,
                  orphan_item_rate=0, fx_missing_rate=0)
DAY5 = date(2026, 11, 5)
NOW = epoch(date(2026, 12, 10)) + 12 * 3600


def rows(body):
    return list(csv.DictReader(io.StringIO(body.decode())))


def items(chaos=CLEAN, day=DAY5, kind="original", at=NOW):
    return files.order_items(CFG, chaos, day, kind, at)


def by_key(body):
    return {(r["order_id"], r["item_id"]): r for r in rows(body)}


def test_items_agree_with_the_orders_the_api_serves():
    totals = defaultdict(int)
    for r in rows(items()):
        totals[r["order_id"]] += int(r["quantity"]) * round(float(r["unit_price"]) * 100)
    d = generate_day(CFG, DAY5)
    expected = {f"ORD-{d.first_index + i}": int(t) for i, t in enumerate(d.total_cents)}
    assert totals.keys() == expected.keys()
    assert sum(totals[k] != expected[k] for k in expected) < 20
    snap = OrderBook(CFG).snapshot(NOW)
    served = {r["order_id"]: r["order_total"] for r in map(snap.record, range(*snap.window(0, NOW)))}
    assert all(served[k] == v / 100 for k, v in expected.items())


@pytest.mark.parametrize("source,chaos", [
    ("order_items", FileChaos()), ("customers", CLEAN), ("customers", FileChaos(add_loyalty_tier=True)),
    ("products", CLEAN)])
def test_headers_follow_the_contract(source, chaos):
    body = {"order_items": lambda: items(chaos), "customers": lambda: files.customers(CFG, chaos, DAY5),
            "products": lambda: files.products(CFG, DAY5)}[source]()
    added = contracts.check_columns(contracts.load(source), body.decode().splitlines()[0].split(","))
    assert added == (["loyalty_tier"] if chaos.add_loyalty_tier else [])


def test_breaking_change_is_caught():
    header = items(FileChaos(rename_unit_price=True)).decode().splitlines()[0].split(",")
    with pytest.raises(contracts.BreakingSchemaChange):
        contracts.check_columns(contracts.load("order_items"), header)


def bad_rows(body):
    pattern = re.compile(r"ORD-\d+,ITEM-\d+,P\d+,\d+,\d+\.\d\d,\d{4}-\d\d-\d\d \d\d:\d\d:\d\d")
    return [x for x in body.decode().splitlines()[1:] if not pattern.fullmatch(x)]


def test_malformed_rate_is_configurable_and_covers_each_kind():
    clean, dirty = items(), items(CLEAN.model_copy(update={"malformed_rate": 0.05}))
    bad = bad_rows(dirty)
    assert not bad_rows(clean)
    assert len(bad) / clean.count(b"\n") == pytest.approx(0.05, abs=0.015)
    assert any(",abc," in b for b in bad) and any(b[0] == '"' for b in bad) and any(b.count(",") == 3 for b in bad)


def test_gaps_early_items_and_orphans():
    d, body = generate_day(CFG, DAY5), items(CLEAN.model_copy(update={
        "early_item_rate": 0.5, "missing_item_rate": 0.05, "orphan_item_rate": 0.01}))
    numbers = {int(r["order_id"][4:]) for r in rows(body)}
    last = d.first_index + len(d.created) - 1
    assert set(range(d.first_index, last + 1)) - numbers
    assert any(last < n <= last + 1000 for n in numbers) and any(n > 10**9 for n in numbers)


def test_scheduled_correction_repairs_the_original():
    chaos = CLEAN.model_copy(update={"correction_rate": 1.0})
    day = next(d for d in (DAY5 + timedelta(n) for n in range(20)) if files.correction_day(CFG, chaos, d))
    assert 2 <= (files.correction_day(CFG, chaos, day) - day).days <= 8
    truth, sent, fixed = by_key(items(day=day)), by_key(items(chaos, day)), by_key(items(chaos, day, "corrected"))
    wrong = {k for k in truth if sent[k] != truth[k]}
    assert wrong and fixed.keys() == truth.keys()
    for k in truth:
        same_value = all(fixed[k][c] == truth[k][c] for c in ("quantity", "unit_price"))
        assert same_value and (fixed[k]["updated_at"] > sent[k]["updated_at"]) == (k in wrong)


def test_forced_correction_changes_lines():
    before, after = by_key(items()), by_key(items(kind="forced"))
    changed = [k for k in before if before[k] != after[k]]
    assert changed and all(after[k]["updated_at"] > before[k]["updated_at"] for k in changed)


def test_customers_change_daily_and_keep_their_identity():
    a, b = ({r["customer_id"]: r for r in rows(files.customers(CFG, CLEAN, DAY5 + timedelta(n)))} for n in (0, 1))
    assert a.keys() <= b.keys()
    changed = [k for k in a if a[k] != b[k]]
    assert len(changed) / len(a) == pytest.approx(0.005, abs=0.001)
    for k in changed:
        assert {c for c in a[k] if a[k][c] != b[k][c]} - {"updated_at"} in ({"region"}, {"marketing_consent"})
        assert b[k]["updated_at"].startswith("2026-11-06")
    assert all(r["email"].endswith("@example.com") and r["phone"].startswith("+1-555-") for r in a.values())


def test_some_customers_and_products_are_sold_before_they_are_listed():
    listed = {r["customer_id"] for r in rows(files.customers(CFG, CLEAN, DAY5))}
    unknown = {f"CUST-{c}" for c in generate_day(CFG, DAY5).customer} - listed
    assert unknown and unknown <= {r["customer_id"] for r in rows(files.customers(CFG, CLEAN, DAY5 + timedelta(7)))}
    catalog = [{r["product_id"]: r for r in rows(files.products(CFG, date(2026, 11, d)))} for d in (8, 15)]
    sold = {f"P{p}" for p in generate_day(CFG, date(2026, 11, 13)).item_product}
    assert sold - catalog[0].keys() and not sold - catalog[1].keys()
    both = catalog[0].keys() & catalog[1].keys()
    assert {c for k in both for c in ("list_price", "category") if catalog[0][k][c] != catalog[1][k][c]} == {
        "list_price", "category"}


def test_full_size_files_meet_the_brief():
    big = SimConfig()
    assert files.customers(big, CLEAN, big.start).count(b"\n") - 1 >= 200_000
    assert files.products(big, big.start).count(b"\n") - 1 >= 5_000


def test_plan_covers_schedule_lateness_and_missing_fx():
    due = [d for d in plan(CFG, FileChaos(), NOW, 38) if d.kind == "original"]
    delay = {(d.source, d.day): (d.at - epoch(d.day)) / 3600 for d in due}
    late = [h - 26 for (s, _), h in delay.items() if s == "order_items" and h != 26]
    assert late and all(1 <= h <= 6 for h in late)
    assert {h for (s, _), h in delay.items() if s == "customers"} == {26}
    assert {h for (s, _), h in delay.items() if s == "fx_rates"} == {26, 50}
    assert all(d.weekday() == 6 and h == 2 for (s, d), h in delay.items() if s == "products")
    assert any(d.kind == "corrected" for d in plan(CFG, FileChaos(), NOW, 38))


def test_hourly_runs_deliver_the_same_files_as_one_late_run(tmp_path):
    a, b = LocalStore(tmp_path / "a"), LocalStore(tmp_path / "b")
    small = SimConfig(start=CFG.start, orders_per_day=50, customers=100, products=20)
    for hour in range(72, -1, -1):
        for d in plan(small, FileChaos(), NOW - hour * 3600, 1):
            deliver(a, small, FileChaos(), d)
    for d in plan(small, FileChaos(), NOW, 4):
        deliver(b, small, FileChaos(), d)
    assert a.list("") == b.list("") and all(a.read(p) == b.read(p) for p in a.list(""))
    assert not any(deliver(b, small, FileChaos(), d) for d in plan(small, FileChaos(), NOW, 4))


def test_marker_is_last_and_describes_the_file(tmp_path):
    class Crash(LocalStore):
        def create(self, path, body):
            raise RuntimeError

    d = Delivery("order_items", DAY5, NOW)
    with pytest.raises(RuntimeError):
        deliver(Crash(tmp_path), CFG, CLEAN, d)
    store = LocalStore(tmp_path)
    assert store.list("") == [f"{d.path}/order_items.csv"]
    assert deliver(store, CFG, CLEAN, d)
    body, marker = store.read(f"{d.path}/order_items.csv"), json.loads(store.read(f"{d.path}/_SUCCESS"))
    assert marker["row_count"] == len(rows(body)) and marker["sha256"] == hashlib.sha256(body).hexdigest()


def test_command_line_forced_delivery(tmp_path, monkeypatch):
    monkeypatch.setenv("SIM_START_DATE", "2026-11-01")
    monkeypatch.setenv("LANDING_STORE", str(tmp_path))
    now = datetime.fromtimestamp(NOW, UTC).isoformat()
    args = ["--force", "order_items", "--date", "2026-12-05", "--now", now, "--chaos", '{"malformed_rate": 0.05}']
    assert main([*args, "--correct"]) == 0
    assert main(["--force", "fx_rates", "--date", "2026-12-05", "--now", now, "--chaos", '{"typo": 1}']) == 1
    assert len(LocalStore(tmp_path).list("landing/order_items/dt=2026-12-05/delivery=20261210T120000Z/")) == 2


def test_fx_file():
    fx = json.loads(files.fx_rates(CFG, DAY5))
    assert fx["rates"].keys() == {"USD", "EUR", "GBP", "INR"} and fx["rates"]["USD"] == 1
    assert (NOW - epoch(DAY5)) > DAY
