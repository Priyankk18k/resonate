import json
from datetime import timedelta

import pytest

from services.common.contracts import BreakingSchemaChange
from services.common.storage import LocalStore
from services.simdata.orders import DAY
from spark.batches import has_work, mark_published
from spark.process import Job, TooManyBadRows
from spark.transforms import customer_token
from tests.lake import CHAOS, DAYS, KEY, Lake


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
    # Finished in Spark but not published yet, for example stopped by the quality gate: it stays on the to-do list.
    processed = LocalStore(lake.root / "processed")
    assert has_work(lake.raw, processed)
    mark_published(processed, "r2")
    assert not has_work(lake.raw, processed)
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
    assert json.loads(row["extra_attributes"])["loyalty_tier"] in {"bronze", "silver", "gold"}


def test_missing_fx_rate_is_filled_in_when_it_arrives(lake):
    lake.orders(DAYS[0])
    lake.job("r1").run()
    assert "missing" in {r["fx_status"] for r in lake.table("orders").values()}
    lake.file("fx_rates", DAYS[0])
    lake.job("r2").run()
    day = [r for r in lake.table("orders").values() if str(r["order_date"]) == str(DAYS[0])]
    assert day and all(r["fx_status"] == "ok" and r["order_total_usd"] for r in day)
