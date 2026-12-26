from datetime import UTC, date, datetime, timedelta
from decimal import Decimal as D

import pytest

from tests.local_bigquery import LocalBigQuery
from warehouse.load import MARTS, parameters
from warehouse.tables import CATALOG, SQL, classification, column, entries

RUN = {"run_id": "r1", "processed_at": "2026-12-10T12:00:00+00:00", "order_dates": []}


@pytest.fixture
def bq():
    return LocalBigQuery()


def order(bq, n, day, usd="10", status="completed", customer="c1", region="US", rec="matched", fx="ok"):
    bq.insert("curated.fact_orders", {
        "order_id": f"o{n}", "order_date": day, "customer_token": customer, "order_status": status,
        "order_total": D(usd or 5), "order_total_usd": usd and D(usd), "region_at_order": region, "fx_status": fx,
        "reconciliation_status": rec, "updated_at": datetime(2026, 12, 1, tzinfo=UTC)})


def customer(bq, token, region="US", segment="retail", consent="Y", current=True, inferred=False):
    bq.insert("curated.dim_customer", {"customer_token": token, "region": region, "segment": segment,
                                       "marketing_consent": consent, "is_current": current, "is_inferred": inferred})


def mart(bq, name, order_by="1, 2"):
    bq.script(f"marts/{name}.sql", parameters(RUN))
    bq.script(f"marts/{name}.sql", parameters(RUN))  # a rebuild must not add rows
    return [tuple(r.values()) for r in bq.query(f"SELECT * FROM marts.{name} ORDER BY {order_by}")]


def day(n):
    return date(2026, 12, n)


def test_daily_sales_reports_missing_fx(bq):
    order(bq, 1, day(1))
    order(bq, 2, day(1), "5")
    order(bq, 3, day(1), None, fx="missing")
    order(bq, 4, day(1), status="refunded")
    order(bq, 5, day(1), region=None)
    assert mart(bq, "daily_sales_by_region") == [(day(1), "UNKNOWN", 1, 10, 0), (day(1), "US", 3, 15, 1)]


def test_frequent_customers_window(bq):
    for i in range(6):
        order(bq, i, date(2026, 11, 11), customer="in")  # the oldest of 30 days ending on 10 December
        order(bq, 10 + i, date(2026, 11, 10 if i == 0 else 11), customer="edge")
    assert mart(bq, "frequent_customers") == [("in", 6, date(2026, 11, 11))]


def test_growth_with_an_empty_day(bq):
    order(bq, 1, day(7), "100")
    order(bq, 2, day(9), "50")
    order(bq, 3, day(10), "75")
    assert mart(bq, "daily_revenue_growth") == [
        (day(7), 100, None, None), (day(8), 0, 100, -1.0), (day(9), 50, 0, None), (day(10), 75, 50, 0.5)]


def test_top_products_keeps_ties(bq):
    for i in range(12):
        bq.insert("curated.fact_order_lines", {"order_id": f"o{i}", "item_id": "1", "order_date": day(1), "product_id": f"P{i:02}",
                                               "order_status": "completed", "line_total_usd": D(100 - min(i, 9))})
    rows = mart(bq, "top_products_monthly", "2, 3")
    assert [r[1] for r in rows] == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 10, 10]


def test_reconciliation_respects_the_grace_period(bq):
    for n, (d, status) in enumerate([(8, "matched"), (8, "mismatch"), (8, "items_pending"), (8, "order_pending"),
                                     (10, "items_pending")]):
        order(bq, n, day(d), rec=status)
    assert [r[0] for r in mart(bq, "reconciliation_exceptions")] == ["o1", "o2", "o3"]


def test_region_change_mid_month(bq):
    customer(bq, "c1", "US", current=False)
    customer(bq, "c1", "EU")
    order(bq, 1, day(1), "10", region="US")
    order(bq, 2, day(9), "20", region="EU")
    assert mart(bq, "monthly_revenue_by_region") == [(day(1), "EU", 20, 30), (day(1), "US", 10, 0)]


def test_repeat_purchase_rate_rolls_over_30_days(bq):
    customer(bq, "c1")
    customer(bq, "c2")
    order(bq, 1, date(2026, 11, 1))
    order(bq, 2, date(2026, 11, 30))
    order(bq, 3, day(1), customer="c2")
    assert [r[2:] for r in mart(bq, "repeat_purchase_rate")] == [(1, 0, 0.0), (1, 1, 1.0), (2, 0, 0.0)]


def test_marketing_audience_needs_current_consent(bq):
    customer(bq, "yes")
    customer(bq, "withdrawn", consent="Y", current=False)
    customer(bq, "withdrawn", consent="N")
    customer(bq, "unknown", consent=None, inferred=True)
    assert bq.query("SELECT customer_token FROM marts.marketing_audience") == [{"customer_token": "yes"}]


@pytest.mark.parametrize("processed,fx,has_lines,expected", [
    (timedelta(days=31, hours=5), "ok", True, "FINAL"), (timedelta(days=31, hours=4), "ok", True, "PROVISIONAL"),
    (timedelta(days=32), "missing", True, "PROVISIONAL"), (timedelta(days=32), "ok", False, "PROVISIONAL")])
def test_a_date_closes_only_when_complete(bq, processed, fx, has_lines, expected):
    order(bq, 1, day(1), fx=fx)
    if has_lines:
        bq.insert("curated.fact_order_lines", {"order_id": "o1", "item_id": "1", "order_date": day(1)})
    bq.insert("ops.partition_status", {"dataset": "fact_orders", "partition_date": day(1), "status": "PROVISIONAL"})
    bq.insert("ops.pipeline_runs", {"run_id": "r1", "processed_at": datetime(2026, 12, 1, tzinfo=UTC) + processed})
    bq.script("finalize.sql", parameters(RUN))
    assert bq.query("SELECT status FROM ops.partition_status") == [{"status": expected}]


def test_catalog_is_complete_and_public_layers_hold_no_pii():
    for name, spec in entries().items():
        assert all(spec[k] for k in ("description", "owner", "grain", "columns")), name
        assert all(len(column(c)[2]) > 3 for c in spec["columns"]), name
        assert name.startswith(("pii_vault.", "audit.access_log")) == (classification(spec) == "pii"), name
    assert {f"marts/{n.split('.')[1]}.sql" for n in CATALOG["tables"] if n.startswith("marts.")} == set(MARTS)
    assert {f"marts.{p.stem}" for p in (SQL / "views").glob("*.sql")} == CATALOG["views"].keys()
