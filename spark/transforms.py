"""Transformation logic. Every function takes and returns DataFrames and does no I/O."""

import hashlib
import hmac
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

MONEY = "decimal(18,2)"
TYPES = {"string": "string", "integer": "int", "decimal": MONEY, "timestamp": "timestamp", "date": "date"}
FORMATS = {"integer": r"^-?\d+$", "timestamp": r"^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d", "date": r"^\d{4}-\d\d-\d\d$"}


def customer_token(key: bytes, customer_id: str) -> str:
    return hmac.new(key, customer_id.encode(), hashlib.sha256).hexdigest()[:32]


def tokenize(key: bytes, column: Column) -> Column:
    # A UDF rather than SQL functions: a key inside a SQL expression would show up in query plans and logs.
    return F.udf(lambda v: None if v is None else customer_token(key, v), StringType())(column)


def validate(df: DataFrame, contract: dict) -> DataFrame:
    """Casts text columns to their contract types and lists the reasons why a row is bad."""
    typed, problems = {}, []
    for name, rule in contract["columns"].items():
        text = F.when(F.trim(F.col(name)) != "", F.trim(F.col(name)))
        value = text.cast(TYPES[rule["type"]])
        good = value.isNotNull()
        if rule["type"] in FORMATS:
            good &= text.rlike(FORMATS[rule["type"]])
        if "pattern" in rule:
            good &= text.rlike(f"^(?:{rule['pattern']})$")
        if "values" in rule:
            good &= value.isin(rule["values"])
        if "min" in rule:
            good &= value >= rule["min"]
        if "max" in rule:
            good &= value <= rule["max"]
        if rule.get("required"):
            problems.append(F.when(text.isNull(), F.lit(f"missing:{name}")))
        problems.append(F.when(text.isNotNull() & ~F.coalesce(good, F.lit(False)), F.lit(f"invalid:{name}")))
        typed[name] = value
    if {"created_at", "updated_at"} <= typed.keys():
        problems.append(F.when(typed["updated_at"] < typed["created_at"], F.lit("invalid:updated_before_created")))
    reasons = F.when(F.col("_corrupt").isNotNull(), F.array(F.lit("malformed_row"))).otherwise(
        F.array_compact(F.array(*problems)))
    return df.withColumns({"_reasons": reasons, **{f"_typed_{n}": v for n, v in typed.items()}})


def latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """One row per key: newest version, then newest arrival, then a content hash so ties never depend on order."""
    content = F.xxhash64(*[c for c, kind in df.dtypes if not kind.startswith("map")])
    order = Window.partitionBy(*keys).orderBy(F.desc("updated_at"), F.desc("arrived_at"), content)
    return df.withColumn("_n", F.row_number().over(order)).filter("_n = 1").drop("_n")


def history(snapshots: DataFrame, key: str, attributes: list[str]) -> DataFrame:
    """Turns snapshots into versions with [valid_from, valid_to). The first version is open to the past."""
    same = Window.partitionBy(key, "updated_at").orderBy(F.desc("source_dt"), F.desc("arrived_at"))
    line = Window.partitionBy(key).orderBy("updated_at")
    return (
        snapshots.withColumn("_n", F.row_number().over(same)).filter("_n = 1")
        .select(
            key, *attributes,
            F.when(F.row_number().over(line) == 1, F.lit("1900-01-01").cast("timestamp"))
            .otherwise(F.col("updated_at")).alias("valid_from"),
            F.lead("updated_at").over(line).alias("valid_to")))


def as_of_join(facts: DataFrame, versions: DataFrame, key: str, strategy: str = "broadcast",
               salts: int = 16) -> DataFrame:
    """Left join to the version that was valid when the order was created.

    One marketplace customer owns about 5% of orders, so a plain shuffle on the customer key would send
    them all to one task. "broadcast" avoids shuffling the facts at all. "salted" is for dimensions too
    big to broadcast: it splits each key over several tasks by copying the dimension once per salt.
    """
    at = F.col("created_at")
    valid = (F.col("valid_from") <= at) & (F.col("valid_to").isNull() | (at < F.col("valid_to")))
    versions = versions.withColumnRenamed(key, "_key")
    match = F.col(key) == F.col("_key")
    if strategy == "broadcast":
        joined = facts.join(F.broadcast(versions), match & valid, "left")
    elif strategy == "salted":
        facts = facts.withColumn("_salt", F.pmod(F.xxhash64("order_id"), F.lit(salts)).cast("int"))
        versions = versions.withColumn("_salt_v", F.explode(F.sequence(F.lit(0), F.lit(salts - 1)))).hint("merge")
        joined = facts.join(versions, match & (F.col("_salt") == F.col("_salt_v")) & valid, "left").drop(
            "_salt", "_salt_v")
    else:
        raise ValueError(f"unknown join strategy {strategy!r}")
    return joined.withColumn("_known", F.col("_key").isNotNull()).drop("_key", "valid_from", "valid_to")


def member_status() -> Column:
    return F.when(F.col("_known"), "known").otherwise("inferred")


def shift(days: set[date], *offsets: int) -> set[date]:
    return {d + timedelta(days=n) for d in days for n in offsets}


def enrich(orders: DataFrame, items: DataFrame, customers: DataFrame, products: DataFrame, fx: DataFrame,
           dates: set[date], strategy: str = "broadcast") -> tuple[DataFrame, DataFrame]:
    """Builds complete order and line partitions for `dates`.

    orders must cover dates and the day after; items must cover files from the day before to the day after,
    because an items file may contain lines for orders created just after midnight.
    """
    wanted = F.col("order_date").isin(sorted(dates))
    orders = latest(orders, ["order_id"]).withColumn("order_date", F.to_date("created_at"))
    first_seen = Window.partitionBy("order_id", "item_id")
    items = latest(items.withColumn("first_dt", F.min("source_dt").over(first_seen)), ["order_id", "item_id"])
    items = items.withColumn("line_total", (F.col("quantity") * F.col("unit_price")).cast(MONEY))

    head = orders.select("order_id", "order_date", "created_at", "customer_token", "order_status", "currency",
                         "order_total", F.col("batch").alias("order_batch"))
    lines = (
        items.select("order_id", "item_id", "product_id", "quantity", "unit_price", "line_total", "updated_at",
                     "first_dt", F.col("batch").alias("item_batch"))
        .join(head, "order_id", "left")
        .withColumn("order_known", F.col("order_date").isNotNull())
        .withColumn("order_date", F.coalesce("order_date", "first_dt"))
        .filter(wanted).drop("first_dt"))

    totals = lines.groupBy("order_id").agg(
        F.sum("line_total").cast(MONEY).alias("item_total"), F.count("*").cast("int").alias("line_count"),
        F.first("order_date").alias("_item_date"))
    facts = (
        orders.filter(wanted)
        .select("order_id", "order_date", "customer_token", "order_status", "currency", "order_total",
                "created_at", "updated_at", F.col("batch").alias("order_batch"))
        .join(totals, "order_id", "full")
        .withColumn("order_date", F.coalesce("order_date", "_item_date")).drop("_item_date")
        .withColumn("line_count", F.coalesce("line_count", F.lit(0)))
        .withColumn("reconciliation_status",
                    F.when(F.col("created_at").isNull(), "order_pending")
                    .when(F.col("item_total").isNull(), "items_pending")
                    .when(F.col("item_total") == F.col("order_total"), "matched")
                    .otherwise("mismatch")))

    facts = as_of_join(facts, customers, "customer_token", strategy)
    facts = facts.withColumn("customer_status", F.when(F.col("created_at").isNotNull(), member_status())).drop("_known")
    facts = to_usd(facts, fx, {"order_total": "order_total_usd"})
    # Lines of a pending order have no creation time yet, so use the file date for the product lookup.
    lines = lines.withColumn("_created", F.col("created_at")).withColumn(
        "created_at", F.coalesce("created_at", F.col("order_date").cast("timestamp")))
    lines = as_of_join(lines, products, "product_id").withColumn("product_status", member_status())
    lines = lines.drop("_known", "created_at").withColumnRenamed("_created", "created_at")
    return facts, to_usd(lines, fx, {"unit_price": "unit_price_usd", "line_total": "line_total_usd"})


def to_usd(df: DataFrame, fx: DataFrame, columns: dict[str, str]) -> DataFrame:
    """A missing rate gives null and fx_status = 'missing'. It never falls back to another day's rate."""
    rates = fx.select(F.col("date").alias("_fx_date"), F.col("currency").alias("_fx_currency"), "fx_rate")
    joined = df.join(F.broadcast(rates), (F.col("order_date") == F.col("_fx_date")) &
                     (F.col("currency") == F.col("_fx_currency")), "left").drop("_fx_date", "_fx_currency")
    joined = joined.withColumn(
        "fx_rate", F.when(F.col("currency") == "USD", F.lit(1).cast("decimal(18,6)")).otherwise(F.col("fx_rate")))
    joined = joined.withColumn("fx_status", F.when(F.col("currency").isNull(), "unknown_currency")
                               .when(F.col("fx_rate").isNull(), "missing").otherwise("ok"))
    return joined.withColumns({new: F.round(F.col(old) * F.col("fx_rate"), 2).cast(MONEY)
                               for old, new in columns.items()})
