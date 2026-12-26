"""The real Spark output, loaded and published by the real SQL."""

import itertools
import json
from glob import glob

import pytest

from tests.lake import CHAOS, DAYS, Lake
from tests.local_bigquery import AssertionFailed, LocalBigQuery
from warehouse.load import MARTS, parameters, staging_jobs

FACTS = ("fact_orders", "fact_order_lines", "dim_customer", "dim_product")


def stage(bq, manifest, lake):
    for job in staging_jobs("p", manifest, str(lake.root / "processed")):
        if "query" in job:
            bq.db.execute(job["query"]["query"])
            continue
        load = job["load"]
        target = f"{load['destinationTable']['datasetId']}.{load['destinationTable']['tableId']}"
        bq.load(target, [f for uri in load["sourceUris"] for f in glob(f"{uri.removesuffix('/*')}/**/*.parquet", recursive=True)])


def publish(bq, manifest, lake):
    stage(bq, manifest, lake)
    for file in ("dq.sql", "publish.sql", *MARTS):
        try:
            bq.script(file, parameters(manifest))
        except AssertionFailed as e:
            raise AssertionFailed(e, bq.query("SELECT check_name, observed FROM ops.dq_results WHERE NOT passed")) from e


def contents(bq, ignore=("run_id", "source_batch")):
    return {t: sorted(str({k: v for k, v in r.items() if k not in ignore}) for r in bq.query(f"SELECT * FROM curated.{t}"))
            for t in FACTS}


@pytest.fixture
def lake(tmp_path, spark):
    return Lake(tmp_path, spark)


def test_runs_publish_once_in_any_order(lake):
    for d in DAYS[:2]:
        lake.day(d)
    first = lake.job("r1").run()
    lake.day(DAYS[2])
    lake.file("order_items", DAYS[0], CHAOS.model_copy(update={"corrected_line_rate": 0.03}), "forced", late=4 * 86400)
    second = lake.job("r2").run()

    bq = LocalBigQuery()
    publish(bq, first, lake)
    before = contents(bq)
    publish(bq, first, lake)
    assert contents(bq) == before
    assert {r["revision"] for r in bq.query("SELECT revision FROM ops.partition_status")} == {1}
    publish(bq, second, lake)
    after = contents(bq)
    assert after != before
    publish(bq, first, lake)  # an old run must not undo a newer one
    assert contents(bq) == after

    expected = lake.table("orders")
    rows = bq.query("SELECT order_id, order_status, order_total_usd, reconciliation_status FROM curated.fact_orders")
    assert {r["order_id"]: tuple(r.values())[1:] for r in rows} == {
        k[0]: (v["order_status"], v["order_total_usd"], v["reconciliation_status"]) for k, v in expected.items()}
    for table, key in (("dim_customer", "customer_token"), ("dim_product", "product_id")):
        bad = bq.query(f"SELECT {key} FROM curated.{table} GROUP BY {key} HAVING COUNTIF(is_current) != 1")
        assert not bad
    status = bq.query("SELECT DISTINCT status, revision FROM ops.partition_status WHERE dataset = 'fact_orders'")
    assert {(r["status"], r["revision"]) for r in status} >= {("PROVISIONAL", 2)}
    # Finance and operations read the same facts.
    totals = [bq.query(q)[0]["n"] for q in (
        "SELECT SUM(completed_orders) AS n FROM marts.finance_daily_sales",
        "SELECT SUM(orders) AS n FROM marts.order_status_by_region WHERE order_status = 'completed'")]
    assert totals[0] == totals[1] > 0


def test_inferred_members_are_fixed_up_and_late_snapshots_fit_in(lake):
    lake.orders(DAYS[2])
    lake.file("order_items", DAYS[2])
    manifests = [lake.job("r1").run()]
    lake.file("customers", DAYS[3])
    lake.file("products", DAYS[3])
    manifests.append(lake.job("r2").run())
    lake.file("customers", DAYS[0])  # an older snapshot, delivered last
    manifests.append(lake.job("r3").run())
    bq = LocalBigQuery()
    stage(bq, manifests[0], lake)
    for f in ("dq.sql", "publish.sql"):
        bq.script(f, parameters(manifests[0]))
    assert {r["is_inferred"] for r in bq.query("SELECT is_inferred FROM curated.dim_customer")} == {True}
    for m in manifests[1:]:
        stage(bq, m, lake)
        bq.script("publish.sql", parameters(m))
    rows = bq.query("SELECT * FROM curated.dim_customer ORDER BY customer_token, valid_from")
    listed = lake.spark.read.parquet(f"{lake.root}/processed/clean/customers").select("customer_token").collect()
    listed = {r["customer_token"] for r in listed}
    assert listed and all(r["is_inferred"] == (r["customer_token"] not in listed) for r in rows)
    assert len(rows) > len({r["customer_token"] for r in rows})
    for a, b in itertools.pairwise(rows):
        if a["customer_token"] == b["customer_token"]:
            assert a["valid_to"] == b["valid_from"] and not a["is_current"]
        else:
            assert a["valid_to"] is None and a["is_current"]


def test_consent_change_is_published_without_any_order_change(lake):
    lake.day(DAYS[0])
    bq = LocalBigQuery()
    stage(bq, lake.job("r1").run(), lake)
    manifest = {"run_id": "r2", "processed_at": "2027-01-01T00:00:00+00:00", "order_dates": [], "outputs": {}, "batches": []}
    bq.db.execute("CREATE TABLE snap AS SELECT * FROM staging.customers WHERE marketing_consent = 'Y' LIMIT 1")
    stage(bq, manifest, lake)
    for consent, stamp in (("Y", "2026-11-01"), ("N", "2026-12-01")):
        bq.db.execute(f"UPDATE snap SET marketing_consent = '{consent}', updated_at = '{stamp}'")
        bq.db.execute("DELETE FROM staging.customers")
        bq.db.execute("INSERT INTO staging.customers SELECT * FROM snap")
        bq.script("publish.sql", parameters(manifest))
        assert len(bq.query("SELECT 1 FROM marts.marketing_audience")) == (consent == "Y")


def test_gate_blocks_bad_data_and_records_why(lake):
    lake.day(DAYS[0])
    manifest = lake.job("r1").run()
    bq = LocalBigQuery()
    stage(bq, manifest, lake)
    bq.db.execute("INSERT INTO staging.orders SELECT * FROM staging.orders LIMIT 1")
    with pytest.raises(AssertionFailed, match="quality gate"):
        bq.script("dq.sql", parameters(manifest))
    failed = bq.query("SELECT check_name FROM ops.dq_results WHERE NOT passed AND severity = 'error'")
    assert failed == [{"check_name": "orders_unique"}]
    assert not bq.query("SELECT 1 FROM curated.fact_orders")


def test_truncated_customer_snapshot_is_blocked(lake):
    lake.day(DAYS[0])
    manifest = lake.job("r1").run()
    bq = LocalBigQuery()
    publish(bq, manifest, lake)
    bq.db.execute("DELETE FROM staging.customers WHERE customer_token < '4'")
    with pytest.raises(AssertionFailed, match="quality gate"):
        bq.script("dq.sql", parameters({**manifest, "run_id": "r2"}))


def test_vault_keeps_the_newest_details(lake):
    for d in DAYS[:2]:
        lake.file("customers", d)
    lake.job("r1").run()
    bq = LocalBigQuery()
    for _ in range(2):
        bq.load("pii_vault.customers_incoming", glob(f"{lake.root}/vault/customers/**/*.parquet", recursive=True))
        bq.script("vault.sql", {})
    counts = bq.query("SELECT COUNT(*) AS n, COUNT(DISTINCT customer_id) AS u FROM pii_vault.customers")[0]
    assert counts["n"] == counts["u"] > 100
    assert not bq.query("SELECT 1 FROM pii_vault.customers_incoming")


def test_job_settings_point_at_the_run(lake):
    manifest = {"run_id": "r", "processed_at": "2026-12-01T00:00:00+00:00", "order_dates": ["2026-11-30"],
                "outputs": {"orders": "gs://b/enriched/orders/run=r"}, "batches": []}
    load = staging_jobs("p", manifest, "gs://b")[0]["load"]
    assert load["hivePartitioningOptions"]["sourceUriPrefix"] == "gs://b/enriched/orders/run=r/{order_date:DATE}"
    json.dumps(load)
