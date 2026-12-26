"""Processes new raw data and publishes it to BigQuery.

process_data starts when raw data arrives, not at a fixed time. Only one run is active at a time, so two runs can
never write the same dates. To rebuild dates from raw, trigger it with "from" and "to".
daily_close runs just before finance starts work: it checks that yesterday is published and closes finished days.
freshness reports how old the published data is. An alert fires when it is too old, or when the reports stop.
"""

import json
import os

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator, BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, Param, task
from shared import DEFAULTS, PROJECT, RAW_FILES, RAW_ORDERS, REGION, RUN_ID, START, event

from services.common.storage import open_store
from spark.batches import has_work, mark_published
from warehouse.load import MARTS, parameters, query_job, snapshot_job, staging_jobs

BUCKETS = {name: f"gs://{os.environ[f'{name.upper()}_BUCKET']}" for name in ("raw", "processed", "vault", "quarantine")}
LOCATION = os.environ["BQ_LOCATION"]


def spark_batch(run_id: str, params: dict) -> dict:
    args = [f"--{name}={uri}" for name, uri in BUCKETS.items()] + [f"--run-id={run_id}"]
    if params["from"]:
        args += [f"--from={params['from']}", f"--to={params['to'] or params['from']}", "--reprocess", "--rebuild"]
    return {
        "pyspark_batch": {"main_python_file_uri": "file:///app/spark/process.py", "args": args},
        "runtime_config": {"version": "2.2", "container_image": os.environ["SPARK_IMAGE"], "properties": {
            "spark.dataproc.driverEnv.TOKEN_KEY_SECRET": os.environ["TOKEN_KEY_SECRET"],
            "spark.dynamicAllocation.maxExecutors": os.getenv("SPARK_MAX_EXECUTORS", "2")}},
        "environment_config": {"execution_config": {
            "service_account": os.environ["SPARK_SERVICE_ACCOUNT"], "subnetwork_uri": os.environ["SUBNET"],
            "staging_bucket": os.environ["PROCESSED_BUCKET"], "ttl": {"seconds": 2400}}},
    }


def load_plan(manifest: dict) -> dict[str, list[dict]]:
    """BigQuery job settings for one Spark run."""
    params = parameters(manifest)
    vault = snapshot_job(PROJECT, "pii_vault.customers_incoming", manifest, f"{BUCKETS['vault']}/customers", "customers")
    return {"staging": staging_jobs(PROJECT, manifest, BUCKETS["processed"]),
            "gate": [query_job("dq.sql", params)], "publish": [query_job("publish.sql", params)],
            "marts": [query_job(f, params) for f in MARTS],
            "vault_load": vault, "vault_merge": [query_job("vault.sql", params)] if vault else []}


@task
def plan(step: str, run: str) -> list[dict]:
    return load_plan(json.loads(open_store(BUCKETS["processed"]).read(f"runs/{run}.json")))[step]


def bigquery(step: str, after, **kwargs):
    """Runs all BigQuery jobs of one step. A step without jobs is skipped."""
    jobs = plan.override(task_id=f"plan_{step}")(step, RUN_ID)
    run = BigQueryInsertJobOperator.partial(
        task_id=step, project_id=PROJECT, location=LOCATION, deferrable=True, **kwargs).expand(configuration=jobs)
    after >> jobs
    return run


with DAG("process_data", schedule=(RAW_ORDERS | RAW_FILES), start_date=START, catchup=False, max_active_runs=1,
         default_args=DEFAULTS, tags=["publish"], doc_md=__doc__,
         params={"from": Param(None, type=["null", "string"], format="date"),
                 "to": Param(None, type=["null", "string"], format="date")}):

    @task.short_circuit
    def new_data(params: dict) -> bool:
        return bool(params["from"]) or has_work(open_store(BUCKETS["raw"]), open_store(BUCKETS["processed"]))

    @task
    def configure(run: str, params: dict) -> dict:
        return spark_batch(run, params)

    @task(trigger_rule="none_failed")
    def finish(run: str) -> None:
        store = open_store(BUCKETS["processed"])
        manifest = json.loads(store.read(f"runs/{run}.json"))
        mark_published(store, run)
        rows, bad = (sum(b[k] for b in manifest["batches"]) for k in ("rows", "bad"))
        event("published", run_id=run, dates=len(manifest["order_dates"]), rows=rows, bad_rows=bad,
              bad_share=bad / rows if rows else 0)

    config = configure(RUN_ID)
    spark = DataprocCreateBatchOperator(
        task_id="spark", project_id=PROJECT, region=REGION, deferrable=True, batch=config,
        batch_id=RUN_ID.replace("dag.dag_id", "dag.dag_id | replace('_', '-')") + "-{{ ti.try_number }}")
    new_data() >> config
    staging = bigquery("staging", spark)
    gate = bigquery("gate", staging, retries=0)
    published = bigquery("publish", gate)
    marts = bigquery("marts", published, max_active_tis_per_dagrun=4)
    vault_account = os.environ["VAULT_SERVICE_ACCOUNT"]
    vault_load = bigquery("vault_load", spark, impersonation_chain=vault_account)
    vault_merge = bigquery("vault_merge", vault_load, impersonation_chain=vault_account)
    [marts, vault_merge] >> finish(RUN_ID)

with DAG("daily_close", schedule=CronDataIntervalTimetable("45 5 * * *", timezone="UTC"), start_date=START,
         catchup=False, max_active_runs=1, default_args=DEFAULTS, tags=["publish"], doc_md=__doc__):
    BigQueryCheckOperator(
        task_id="yesterday_is_published", gcp_conn_id="google_cloud_default", location=LOCATION, use_legacy_sql=False,
        sql="SELECT COUNT(*) FROM ops.partition_status WHERE dataset = 'fact_orders' AND row_count > 0 "
            "AND partition_date = DATE_SUB(DATE '{{ data_interval_end | ds }}', INTERVAL 1 DAY)",
    ) >> BigQueryInsertJobOperator(
        task_id="finalize", project_id=PROJECT, location=LOCATION, trigger_rule="all_done",
        configuration=query_job("finalize.sql", {"final_after_days": ("INT64", int(os.getenv("FINAL_AFTER_DAYS", "31")))}))

with DAG("freshness", schedule="*/15 * * * *", start_date=START, catchup=False, max_active_runs=1,
         default_args=DEFAULTS, tags=["monitoring"], doc_md=__doc__):

    @task
    def report() -> None:
        hook = BigQueryHook(use_legacy_sql=False, location=LOCATION)
        for dataset, minutes in hook.get_records(
                "SELECT dataset, TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(processed_at), MINUTE) "
                "FROM ops.partition_status GROUP BY dataset"):
            event("freshness", dataset=dataset, minutes_behind=minutes)

    report()
