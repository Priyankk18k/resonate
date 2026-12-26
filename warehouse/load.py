"""Loads one Spark run into BigQuery: staging, quality gate, publish, marts.

The job settings are plain dictionaries, so Airflow's BigQueryInsertJobOperator can run the same steps.
"""

import argparse
import json
import logging
import os
import sys
from datetime import date, datetime

from services.common import logs
from services.common.storage import open_store
from spark.batches import mark_published
from warehouse.tables import SQL, apply

log = logging.getLogger("warehouse")
MARTS = sorted(p.relative_to(SQL).as_posix() for p in (SQL / "marts").glob("*.sql"))


def parameters(manifest: dict, run_date: str | None = None, final_after_days: int = 31) -> dict[str, tuple]:
    """Name to (type, value). An array type is written as [TYPE]."""
    processed = manifest["processed_at"]
    return {"run_id": ("STRING", manifest["run_id"]), "processed_at": ("TIMESTAMP", processed),
            "order_dates": ("[DATE]", manifest["order_dates"]),
            "run_date": ("DATE", run_date or str(datetime.fromisoformat(processed).date())),
            "final_after_days": ("INT64", final_after_days)}


def query_job(file: str, params: dict[str, tuple]) -> dict:
    query, items = (SQL / file).read_text(), []
    for name, (kind, value) in params.items():
        if f"@{name}" not in query:
            continue
        if kind.startswith("["):
            inner = kind.strip("[]")
            items.append({"name": name, "parameterType": {"type": "ARRAY", "arrayType": {"type": inner}},
                          "parameterValue": {"arrayValues": [{"value": v} for v in value]}})
        else:
            items.append({"name": name, "parameterType": {"type": kind}, "parameterValue": {"value": str(value)}})
    return {"query": {"query": query, "useLegacySql": False, "parameterMode": "NAMED", "queryParameters": items}}


def load_job(project: str, table: str, uris: list[str], prefix: str) -> dict:
    dataset, name = table.split(".")
    return {"load": {"sourceUris": uris, "sourceFormat": "PARQUET", "ignoreUnknownValues": True,
                     "writeDisposition": "WRITE_TRUNCATE_DATA",  # keeps the schema and its policy tags
                     "hivePartitioningOptions": {"mode": "CUSTOM", "sourceUriPrefix": prefix},
                     "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": name}}}


def staging_jobs(project: str, manifest: dict, processed: str) -> list[dict]:
    """Fills all four staging tables. One without new data is emptied, so nothing is left from an earlier run."""
    jobs = []
    for name in ("orders", "order_lines"):
        path = manifest["outputs"].get(name)
        jobs += [load_job(project, f"staging.{name}", [f"{path}/*"], path + "/{order_date:DATE}")] if path else [
            clear_job(f"staging.{name}")]
    for source in ("customers", "products"):
        jobs += snapshot_job(project, f"staging.{source}", manifest, f"{processed}/clean/{source}", source) or [
            clear_job(f"staging.{source}")]
    return jobs


def clear_job(table: str) -> dict:
    return {"query": {"query": f"DELETE FROM {table} WHERE TRUE", "useLegacySql": False}}


def snapshot_job(project: str, table: str, manifest: dict, root: str, source: str) -> list[dict]:
    batches = [b["batch"] for b in manifest["batches"] if b["source"] == source and b["rows"] > b["bad"]]
    return [load_job(project, table, [f"{root}/batch={b}/*" for b in batches], root + "/{batch:STRING}")] if batches else []


def run(client, configs: list[dict], run_id: str) -> None:
    label = "".join(c if c.isalnum() or c in "-_" else "_" for c in run_id.lower())[:63]
    for config in configs:
        job = client.create_job({**config, "labels": {"run_id": label}})
        job.result()
        log.info("job done", extra={"fields": {"job_id": job.job_id, "type": job.job_type}})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=("init", "publish", "vault", "finalize"))
    parser.add_argument("--run-id")
    parser.add_argument("--run-date", type=date.fromisoformat)
    parser.add_argument("--final-after-days", type=int, default=31)
    args = parser.parse_args(argv)
    if args.step != "init" and not args.run_id:
        parser.error("--run-id is required")
    logs.configure("warehouse", run_id=args.run_id)
    try:
        from google.cloud import bigquery

        client = bigquery.Client(project=os.environ["PROJECT_ID"], location=os.environ["BQ_LOCATION"])
        if args.step == "init":
            apply(client, json.loads(os.environ["POLICY_TAGS"]))
            return 0
        processed = os.environ["PROCESSED_STORE"].rstrip("/")
        body = open_store(processed).read(f"runs/{args.run_id}.json")
        if body is None:
            raise FileNotFoundError(f"run {args.run_id} has no manifest, so it did not finish")
        manifest = json.loads(body)
        params = parameters(manifest, args.run_date and str(args.run_date), args.final_after_days)
        if args.step == "vault":
            root = f"{os.environ['VAULT_STORE'].rstrip('/')}/customers"
            loads = snapshot_job(client.project, "pii_vault.customers_incoming", manifest, root, "customers")
            configs = [*loads, query_job("vault.sql", params)] if loads else []
        elif args.step == "finalize":
            configs = [query_job("finalize.sql", params)]
        elif not manifest["batches"] and not manifest["outputs"]:
            configs = []  # nothing new
        else:
            configs = [*staging_jobs(client.project, manifest, processed),
                       *(query_job(f, params) for f in ("dq.sql", "publish.sql", *MARTS))]
        run(client, configs, args.run_id)
        if args.step == "publish":
            mark_published(open_store(processed), args.run_id)
        return 0
    except Exception:
        log.exception("warehouse step failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
