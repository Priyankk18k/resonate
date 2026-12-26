from datetime import UTC, date, datetime
from decimal import Decimal as D

import pytest

from services.common import contracts
from spark import transforms as T

DAY = date(2026, 12, 1)
LINEAGE = "source_dt date, arrived_at timestamp, batch string"


def ts(day, hour=0):
    return datetime(2026, 12, day, hour, tzinfo=UTC)


NOON = ts(1, 12)


def test_token_is_keyed_and_stable(spark):
    a, b = b"a" * 32, b"b" * 32
    df = spark.createDataFrame([("CUST-1",), (None,)], "id string")
    column = [r[0] for r in df.select(T.tokenize(a, df.id)).collect()]
    assert column == [T.customer_token(a, "CUST-1"), None]
    assert T.customer_token(a, "CUST-1") != T.customer_token(b, "CUST-1")
    plan = df.select(T.tokenize(b"visible-key-visible-key-visible-key", df.id))._jdf.queryExecution().toString()
    assert "visible-key" not in plan


@pytest.mark.parametrize("change,reason", [
    ({}, None), ({"quantity": "abc"}, "invalid:quantity"), ({"quantity": "2.5"}, "invalid:quantity"),
    ({"quantity": "0"}, "invalid:quantity"), ({"quantity": "1001"}, "invalid:quantity"),
    ({"unit_price": "-1"}, "invalid:unit_price"), ({"unit_price": None}, "missing:unit_price"),
    ({"product_id": " "}, "missing:product_id"), ({"order_id": "X-1"}, "invalid:order_id"),
    ({"updated_at": "2026"}, "invalid:updated_at"), ({"updated_at": "2026-13-01 00:00:00"}, "invalid:updated_at"),
    ({"_corrupt": "junk"}, "malformed_row")])
def test_validation_reasons(spark, change, reason):
    row = {"order_id": "ORD-1", "item_id": "ITEM-1", "product_id": "P1", "quantity": "2", "unit_price": "5.00",
           "updated_at": "2026-12-01 10:00:00", "_corrupt": None, **change}
    df = spark.createDataFrame([tuple(row.values())], ", ".join(f"{c} string" for c in row))
    assert T.validate(df, contracts.load("order_items")).first()["_reasons"] == ([reason] if reason else [])


@pytest.mark.parametrize("change,reason", [
    ({}, None), ({"order_status": "lost"}, "invalid:order_status"), ({"currency": "XYZ"}, "invalid:currency"),
    ({"updated_at": "2026-11-30T00:00:00Z"}, "invalid:updated_before_created")])
def test_order_validation(spark, change, reason):
    row = {"order_id": "ORD-1", "customer_id": "CUST-1", "order_status": "placed", "order_total": "1500.0",
           "currency": "USD", "created_at": "2026-12-01T10:00:00Z", "updated_at": "2026-12-01T10:00:00Z",
           "_corrupt": None, **change}
    df = spark.createDataFrame([tuple(row.values())], ", ".join(f"{c} string" for c in row))
    assert T.validate(df, contracts.load("orders")).first()["_reasons"] == ([reason] if reason else [])


def test_latest_prefers_version_then_arrival_and_ignores_input_order(spark):
    rows = [("a", 1, ts(2), ts(1)), ("a", 2, ts(1), ts(9)), ("b", 3, ts(1), ts(1)), ("b", 4, ts(1), ts(2)),
            ("c", 5, ts(1), ts(1)), ("c", 6, ts(1), ts(1))]
    schema = "k string, v int, updated_at timestamp, arrived_at timestamp"
    results = [{r.k: r.v for r in T.latest(spark.createDataFrame(x, schema), ["k"]).collect()} for x in (rows, rows[::-1])]
    assert results[0] == results[1] and results[0]["a"] == 1 and results[0]["b"] == 4


def world(spark, orders, items, customers=(), products=(), fx=()):
    versions = spark.createDataFrame(list(customers), "customer_token string, region string, updated_at timestamp, "
                                     "source_dt date, arrived_at timestamp")
    catalog = spark.createDataFrame(list(products), "product_id string, category string, updated_at timestamp, "
                                    "source_dt date, arrived_at timestamp")
    return (
        spark.createDataFrame([(*o, DAY, ts(1), "b") for o in orders],
                              "order_id string, customer_token string, order_status string, order_total decimal(18,2), "
                              f"currency string, created_at timestamp, updated_at timestamp, {LINEAGE}"),
        spark.createDataFrame([(*i, ts(2), "b") for i in items],
                              "order_id string, item_id string, product_id string, quantity int, unit_price decimal(18,2), "
                              f"updated_at timestamp, {LINEAGE}"),
        T.history(versions, "customer_token", ["region"]), T.history(catalog, "product_id", ["category"]),
        spark.createDataFrame(list(fx), "date date, currency string, fx_rate decimal(18,6)"))


def order(oid, total="10.00", currency="USD", customer="c1", created=NOON, updated=None, status="completed"):
    return (oid, customer, status, D(total), currency, created, updated or created)


def item(oid, line="ITEM-1", quantity=2, price="5.00", dt=DAY, product="P1", updated=NOON):
    return (oid, line, product, quantity, D(price), updated, dt)


def by_id(df):
    return {r["order_id"]: r for r in df.collect()}


def test_reconciliation_classes_and_midnight_orders(spark):
    orders = [order("ok"), order("wrong", "11.00"), order("empty"), order("early", created=ts(2, 1), updated=ts(2, 1))]
    items = [item("ok"), item("wrong"), item("early"), item("orphan")]
    facts, lines = T.enrich(*world(spark, orders, items), {DAY})
    assert {k: r["reconciliation_status"] for k, r in by_id(facts).items()} == {
        "ok": "matched", "wrong": "mismatch", "empty": "items_pending", "orphan": "order_pending"}
    assert set(by_id(lines)) == {"ok", "wrong", "orphan"}
    facts, _ = T.enrich(*world(spark, orders, items), {date(2026, 12, 2)})
    assert {k: r["reconciliation_status"] for k, r in by_id(facts).items()} == {"early": "matched"}


def test_usd_conversion_never_guesses(spark):
    orders = [order("usd"), order("eur", currency="EUR"), order("inr", currency="INR")]
    fx = [(DAY, "EUR", D("1.1")), (date(2026, 11, 30), "INR", D("0.01"))]
    facts = by_id(T.enrich(*world(spark, orders, [item("eur")], fx=fx), {DAY})[0])
    assert (facts["usd"]["order_total_usd"], facts["eur"]["order_total_usd"]) == (D("10.00"), D("11.00"))
    assert facts["inr"]["order_total_usd"] is None and facts["inr"]["fx_status"] == "missing"


@pytest.mark.parametrize("strategy", ["broadcast", "salted"])
def test_point_in_time_customer_with_a_skewed_key(spark, strategy):
    customers = [("c1", "US", ts(1), DAY, ts(2)), ("c1", "EU", ts(1, 12), DAY, ts(2))]
    orders = [order(f"o{i}", created=ts(1, 6 if i % 2 else 18)) for i in range(200)]
    orders += [order("old", created=ts(1)), order("new", customer="c2")]
    facts = by_id(T.enrich(*world(spark, orders, [], customers), {DAY}, strategy)[0])
    assert len(facts) == 202
    assert all(facts[f"o{i}"]["region"] == ("US" if i % 2 else "EU") for i in range(200))
    assert (facts["new"]["region"], facts["new"]["customer_status"]) == (None, "inferred")
    assert facts["old"]["customer_status"] == "known"


def test_product_lookup_and_line_totals(spark):
    products = [("P1", "Home", ts(1), DAY, ts(2))]
    items = [item("a", quantity=3, price="1.10"), item("a", "ITEM-2", product="P2")]
    _, lines = T.enrich(*world(spark, [order("a")], items, products=products), {DAY})
    rows = {r["item_id"]: r for r in lines.collect()}
    assert (rows["ITEM-1"]["line_total"], rows["ITEM-1"]["category"]) == (D("3.30"), "Home")
    assert rows["ITEM-2"]["product_status"] == "inferred"
