"""Raw to processed.

1. Clean: every new raw batch is validated, tokenized and written once. Bad rows go to quarantine.
2. Enrich: the order dates affected by those batches are rebuilt in full from the clean data.

Output goes to enriched/<table>/run=<run_id>/order_date=.../ and runs/<run_id>.json is written last. Loaders
must start from that manifest, so an unfinished or failed run publishes nothing.
"""

import argparse
import json
import logging
import os
import re
import sys
from collections import defaultdict
from datetime import UTC, date, datetime

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType

from services.common import contracts, logs
from services.common.storage import open_store
from spark import transforms as T
from spark.batches import FILES, Batch, State, columns, discover, parallel

log = logging.getLogger("spark-process")
SOURCES = ("orders", *FILES)
CUSTOMER_ATTRIBUTES = ["region", "segment", "marketing_consent"]


class TooManyBadRows(Exception):
    pass


def spark_session(**extra: str) -> SparkSession:
    builder = SparkSession.builder.appName("resonate-process")
    for key, value in {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
        # With pruning on, a malformed line is missed when its broken column is not selected.
        "spark.sql.csv.parser.columnPruning.enabled": "false",
        **extra,
    }.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


class Job:
    def __init__(self, spark: SparkSession, raw: str, processed: str, vault: str, quarantine: str, key: bytes,
                 run_id: str, max_bad: float | None = None, lookback: int = 30, strategy: str = "broadcast"):
        if len(key) < 32:
            raise ValueError("the tokenization key must have at least 32 bytes")
        if not re.fullmatch(r"[\w.-]+", run_id):
            raise ValueError("run_id may contain only letters, digits, '_', '.' and '-'")
        self.spark, self.key, self.run_id = spark, key, run_id
        self.raw, self.processed, self.vault, self.quarantine = (
            u.rstrip("/") for u in (raw, processed, vault, quarantine))
        self.raw_store, self.store = open_store(raw), open_store(processed)
        self.max_bad, self.lookback, self.strategy = max_bad, lookback, strategy
        # Taken before any input is read: a run with a later time has seen at least the same data.
        self.processed_at = datetime.now(UTC)
        self.state = State(self.store)

    def run(self, sources=SOURCES, first: date | None = None, last: date | None = None,
            reprocess: bool = False, rebuild: bool = False) -> dict:
        found = discover(self.raw_store, sources, first, last)
        todo = [b for b in found if reprocess
                or self.state.all.get((b.source, b.id), {}).get("version") != b.version]
        groups = defaultdict(list)
        for batch, names in zip(todo, parallel(lambda b: columns(self.raw_store, b), todo), strict=True):
            contract = contracts.load(batch.source)
            added = contracts.check_columns(contract, names) if names else []  # raises on a breaking change
            if added:
                log.warning("new columns", extra={"fields": {"source": batch.source, "columns": added}})
            groups[batch.source, tuple(names or contract["columns"])].append(batch)
        cleaned = [entry for (source, names), batches in groups.items()
                   for entry in self.clean(contracts.load(source), list(names), batches)]

        pending = self.state.pending()
        dates = self.changed_dates(pending)
        if rebuild:
            dates |= {d for d in self.order_dates() if (not first or d >= first) and (not last or d <= last)}
        outputs = self.enrich(dates) if dates else {}
        manifest = {"run_id": self.run_id, "processed_at": self.processed_at.isoformat(),
                    "order_dates": sorted(map(str, dates)), "outputs": outputs,
                    "batches": [{k: s[k] for k in ("source", "batch", "rows", "bad", "reasons")} for s in pending],
                    "cleaned": len(cleaned)}
        self.store.replace(f"runs/{self.run_id}.json", json.dumps(manifest, indent=1).encode())
        for entry in pending:
            self.state.save({**entry, "enriched_by": self.run_id})
        log.info("run finished", extra={"fields": {
            "batches": len(cleaned), "dates": len(dates), "bad_rows": sum(s["bad"] for s in pending), **outputs}})
        return manifest

    # --- clean ---------------------------------------------------------------------------------------------

    def read(self, contract: dict, names: list[str], batches: list[Batch]) -> DataFrame:
        paths = [f"{self.raw}/{f}" for b in batches for f in b.files]
        text = StructType([StructField(n, StringType()) for n in names])
        path = F.col("_metadata.file_path").alias("_path")
        if contract["source"] == "orders":
            schema = StructType([StructField("data", ArrayType(text))])
            pages = self.spark.read.schema(schema).option("mode", "FAILFAST").option("multiLine", True).json(paths)
            df = pages.select(F.explode("data").alias("r"), path).select(
                "r.*", "_path", F.lit(None).cast("string").alias("_corrupt"))
        elif contract["source"] == "fx_rates":
            schema = StructType([StructField("date", StringType()), StructField("base", StringType()),
                                 StructField("rates", MapType(StringType(), StringType()))])
            df = self.spark.read.schema(schema).option("multiLine", True).option("mode", "FAILFAST").json(paths)
            df = df.select("*", path)
        else:
            schema = StructType([*text, StructField("_corrupt", StringType())])
            df = (self.spark.read.schema(schema).option("header", True).option("escape", '"')
                  .option("columnNameOfCorruptRecord", "_corrupt").csv(paths).select("*", path))
        arrived = F.regexp_extract("_path", r"/(?:window=\w+_|delivery=)(\w+)/", 1)
        window = F.regexp_extract("_path", r"/window=(\w+)/", 1)
        dt = F.regexp_extract("_path", r"/dt=([\d-]+)/", 1)
        return df.withColumns({
            "source_dt": dt.cast("date"), "arrived_at": F.to_timestamp(arrived, "yyyyMMdd'T'HHmmss'Z'"),
            "batch": F.when(window != "", window).otherwise(F.concat_ws("_", dt, arrived)),
            "clean_run_id": F.lit(self.run_id)}).drop("_path")

    def clean(self, contract: dict, names: list[str], batches: list[Batch]) -> list[dict]:
        source, rules = contract["source"], contract["columns"]
        lineage = ["source_dt", "arrived_at", "batch", "clean_run_id"]
        df = self.read(contract, names, batches)
        if source == "fx_rates":
            return self.clean_fx(df, contract, batches)

        df = T.validate(df, contract)
        if "customer_id" in rules:
            df = df.withColumn("customer_token", T.tokenize(self.key, F.col("_typed_customer_id")))
            # Customers who asked to be deleted (services/customer_erasure), in case the source sends them again.
            if erased := [p.removeprefix("erased/") for p in self.store.list("erased/")]:
                gone = F.coalesce(F.col("customer_token").isin(erased), F.lit(False))
                df = df.filter(~gone) if source == "customers" else df.withColumn(
                    "customer_token", F.when(gone, "erased").otherwise(F.col("customer_token")))
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            is_bad = F.size("_reasons") > 0
            day = F.to_date("_typed_created_at") if "created_at" in rules else F.col("source_dt")
            stats = {r["batch"]: r for r in df.groupBy("batch").agg(
                F.count("*").alias("rows"), F.sum(is_bad.cast("int")).alias("bad"),
                F.collect_set(F.when(~is_bad, day)).alias("dates")).collect()}
            reasons = defaultdict(dict)
            for r in df.select("batch", F.explode("_reasons").alias("reason")).groupBy("batch", "reason").count().collect():
                reasons[r["batch"]][r["reason"]] = r["count"]
            limit = contract["quality"]["max_bad_row_fraction"] if self.max_bad is None else self.max_bad
            for name, r in stats.items():
                if r["bad"] > limit * r["rows"]:
                    raise TooManyBadRows(f"source '{source}', batch {name}: {r['bad']} of {r['rows']} rows are bad "
                                         f"(limit {limit:.2%}): {dict(reasons[name])}")

            public = [c for c, rule in rules.items() if rule["classification"] == "internal"]
            token = ["customer_token"] if "customer_id" in rules else []
            extras = [c for c in names if c not in rules]
            pairs = [x for c in extras for x in (F.lit(c), F.col(f"`{c}`"))]
            extra = (F.create_map(*pairs) if pairs else F.create_map()).cast("map<string,string>")
            good = df.filter(~is_bad)
            self.write(good.select(*token, *[F.col(f"_typed_{c}").alias(c) for c in public],
                                   F.to_json(extra).alias("extra_attributes"), *lineage), f"{self.processed}/clean/{source}", "batch")
            # Quarantine never holds personal data: only internal columns, and raw text only for harmless sources.
            sensitive = len(public) < len(rules)
            self.write(df.filter(is_bad).select(
                *(token or [F.lit(None).cast("string").alias("customer_token")]), F.col("_reasons").alias("reasons"),
                F.to_json(F.struct(*public)).alias("record"),
                (F.lit(None).cast("string") if sensitive else F.col("_corrupt")).alias("raw_text"), *lineage),
                f"{self.quarantine}/{source}", "batch")
            if any(rule["classification"] == "pii" for rule in rules.values()):
                pii = [c for c, rule in rules.items() if rule["classification"] == "pii"]
                self.write(good.select("customer_token", *[F.col(f"_typed_{c}").alias(c) for c in
                                                           ("customer_id", *pii, "updated_at")], *lineage),
                           f"{self.vault}/{source}", "batch")
        finally:
            df.unpersist()
        saved = []
        for b in batches:
            r = stats.get(b.id)
            saved.append(self.done(b, r["rows"] if r else 0, r["bad"] if r else 0,
                                   sorted(map(str, r["dates"])) if r else [], reasons.get(b.id, {})))
        return saved

    def clean_fx(self, df: DataFrame, contract: dict, batches: list[Batch]) -> list[dict]:
        rows = df.collect()  # one tiny row per day
        needed = set(contract["columns"]["rates"]["required_keys"])
        for r in rows:
            rates = {c: float(v or 0) for c, v in (r["rates"] or {}).items()}
            if r["base"] != "USD" or r["date"] != str(r["source_dt"]) or not needed <= rates.keys() \
                    or not all(0 < v < float("inf") for v in rates.values()) or rates["USD"] != 1:
                raise TooManyBadRows(f"source 'fx_rates', batch {r['batch']}: invalid rates")
        long = df.select(F.col("date").cast("date"), F.explode("rates").alias("currency", "fx_rate"), "source_dt",
                         "arrived_at", "batch", "clean_run_id")
        self.write(long.withColumn("fx_rate", F.col("fx_rate").cast("decimal(18,6)")),
                   f"{self.processed}/clean/fx_rates", "batch")
        return [self.done(b, 1, 0, [str(b.dt)], {}) for b in batches]

    def done(self, b: Batch, rows: int, bad: int, dates: list[str], reasons: dict) -> dict:
        entry = {"source": b.source, "batch": b.id, "dt": str(b.dt), "version": b.version, "rows": rows, "bad": bad,
                 "dates": dates, "reasons": reasons, "run_id": self.run_id, "enriched_by": None}
        self.state.save(entry)
        return entry

    @staticmethod
    def write(df: DataFrame, path: str, partition: str) -> None:
        # One file per partition: partitions here are far below the 128 MB that suits Parquet.
        df.repartition(partition).write.mode("overwrite").partitionBy(partition).parquet(path)

    # --- enrich --------------------------------------------------------------------------------------------

    def load(self, source: str, entries: list[dict]) -> DataFrame | None:
        paths = [f"{self.processed}/clean/{source}/batch={s['batch']}" for s in entries if s["rows"] > s["bad"]]
        if not paths:
            return None
        return self.spark.read.option("basePath", f"{self.processed}/clean/{source}").parquet(*paths)

    def order_dates(self) -> set[date]:
        return {date.fromisoformat(d) for s in ("orders", "order_items") for e in self.state.of(s) for d in e["dates"]}

    def covering(self, source: str, dates: set[date]) -> DataFrame | None:
        names = set(map(str, dates))
        return self.load(source, [s for s in self.state.of(source) if names & set(s["dates"])])

    def changed_dates(self, pending: list[dict]) -> set[date]:
        by_source = defaultdict(set)
        for s in pending:
            by_source[s["source"]] |= {date.fromisoformat(d) for d in s["dates"]}
        # A new order can resolve a pending line in the previous day's file, and an items file can hold
        # lines for orders created just after midnight.
        dates = T.shift(by_source["orders"], -1, 0) | T.shift(by_source["order_items"], 0, 1) | by_source["fx_rates"]
        known = self.order_dates()
        for source, key in (("customers", "customer_token"), ("products", "product_id")):
            fresh = [s for s in pending if s["source"] == source]
            if fresh and known:
                dates |= self.dimension_dates(source, key, fresh, known)
        return dates & known

    def dimension_dates(self, source: str, key: str, fresh: list[dict], known: set[date]) -> set[date]:
        """Order dates whose rows would get a different customer or product version."""
        start = min(date.fromisoformat(s["dt"]) for s in fresh)
        recent = {d for d in known if (start - d).days <= self.lookback}
        older = [s for s in self.state.of(source) if s["dt"] < str(start)]
        new = self.load(source, fresh)
        if new is None or not recent:
            return set()
        new = new.select(key, "updated_at").distinct()
        previous = self.load(source, older[-1:])
        if previous is None:
            return recent
        previous = previous.select(key, "updated_at").distinct()
        changed = new.join(previous, [key, "updated_at"], "left_anti").join(
            previous.select(key, F.lit(True).alias("_old")).distinct(), key, "left")
        changed = changed.withColumn("_from", F.when(F.col("_old"), F.to_date("updated_at"))).drop("updated_at", "_old")
        facts = self.covering("orders" if source == "customers" else "order_items", recent)
        if facts is None:
            return set()
        day = F.to_date("created_at") if source == "customers" else F.col("source_dt")
        rows = (facts.select(key, day.alias("d")).distinct().join(F.broadcast(changed), key)
                .filter(F.col("_from").isNull() | (F.col("d") >= F.col("_from"))).select("d").distinct().collect())
        hit = {r["d"] for r in rows}
        return (hit if source == "customers" else T.shift(hit, 0, 1)) & recent

    def snapshots(self, dates: set[date]) -> list[dict]:
        """The newest snapshot, plus the ones in force at the start and end of each date."""
        entries = self.state.of("customers")
        chosen = {s["batch"]: s for s in entries[-1:]}
        for d in T.shift(dates, -1, 0):
            for s in [e for e in entries if e["dt"] <= str(d)][-1:]:
                chosen[s["batch"]] = s
        return list(chosen.values())

    def empty(self, schema: str) -> DataFrame:
        return self.spark.createDataFrame([], schema)

    def enrich(self, dates: set[date]) -> dict:
        lineage = "source_dt date, arrived_at timestamp, batch string"
        orders = self.covering("orders", T.shift(dates, 0, 1))
        if orders is None:
            orders = self.empty("order_id string, customer_token string, order_status string, order_total decimal(18,2), "
                                f"currency string, created_at timestamp, updated_at timestamp, {lineage}")
        items = self.covering("order_items", T.shift(dates, -1, 0, 1))
        if items is None:
            items = self.empty("order_id string, item_id string, product_id string, quantity int, "
                               f"unit_price decimal(18,2), updated_at timestamp, {lineage}")
        customers = self.load("customers", self.snapshots(dates))
        if customers is None:
            customers = self.empty("customer_token string, region string, segment string, marketing_consent string, "
                                   f"updated_at timestamp, {lineage}")
        products = self.load("products", self.state.of("products"))
        if products is None:
            products = self.empty(f"product_id string, product_name string, category string, updated_at timestamp, {lineage}")
        fx = self.covering("fx_rates", dates)
        fx = self.empty("date date, currency string, fx_rate decimal(18,6)") if fx is None else (
            fx.withColumn("updated_at", F.col("arrived_at")).transform(lambda d: T.latest(d, ["date", "currency"])))

        facts, lines = T.enrich(
            orders, items,
            T.history(customers, "customer_token", CUSTOMER_ATTRIBUTES)
            .withColumnsRenamed({c: f"{c}_at_order" for c in CUSTOMER_ATTRIBUTES}),
            T.history(products, "product_id", ["product_name", "category"]), fx, dates, self.strategy)
        outputs = {}
        for name, df in (("orders", facts), ("order_lines", lines)):
            path = f"{self.processed}/enriched/{name}/run={self.run_id}"
            df = df.withColumn("run_id", F.lit(self.run_id))
            # "static" clears leftovers when a crashed run is retried with the same run_id.
            (df.repartition("order_date").write.mode("overwrite").option("partitionOverwriteMode", "static")
             .partitionBy("order_date").parquet(path))
            outputs[name] = path
        return outputs


def tokenization_key(name: str | None) -> bytes:
    """name is a Secret Manager version. TOKEN_KEY is only for local runs."""
    if name:
        from google.cloud import secretmanager

        return secretmanager.SecretManagerServiceClient().access_secret_version(name=name).payload.data
    return os.environ["TOKEN_KEY"].encode()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("raw", "processed", "vault", "quarantine", "run-id"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--token-key-secret", help="Secret Manager version that holds the tokenization key")
    parser.add_argument("--sources", nargs="+", choices=SOURCES, default=SOURCES)
    parser.add_argument("--from", dest="first", type=date.fromisoformat, help="first raw date to consider")
    parser.add_argument("--to", dest="last", type=date.fromisoformat, help="last raw date to consider")
    parser.add_argument("--reprocess", action="store_true", help="clean batches again even if already done")
    parser.add_argument("--rebuild", action="store_true", help="rebuild every order date in the range")
    parser.add_argument("--max-bad-fraction", type=float, help="overrides the contract")
    parser.add_argument("--lookback-days", type=int, default=30)
    parser.add_argument("--customer-join", choices=("broadcast", "salted"), default="broadcast")
    args = parser.parse_args(argv)
    logs.configure("spark-process", run_id=args.run_id)
    try:
        job = Job(spark_session(), args.raw, args.processed, args.vault, args.quarantine,
                  tokenization_key(args.token_key_secret),
                  args.run_id, args.max_bad_fraction, args.lookback_days, args.customer_join)
        job.run(args.sources, args.first, args.last, args.reprocess, args.rebuild)
        return 0
    except Exception:
        log.exception("processing failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
