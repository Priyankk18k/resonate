"""Brings source data into the raw layer. One DAG per source frequency.

Late items policy
  02:00 UTC  files for the previous day are due
  05:00      cut-off. A missing file raises an alert, and the day is published without it as PROVISIONAL
  any time   late_files picks up late and corrected files within the hour, and the affected days are rebuilt
  day + 31   the day becomes FINAL (see publish.py)
"""

import os
from datetime import UTC, datetime, timedelta

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.sdk import DAG, CronDataIntervalTimetable, Param, TriggerRule, task
from shared import DEFAULTS, PROJECT, RAW_FILES, RAW_ORDERS, REGION, RUN_ID, START, cloud_run_job

LANDING = os.environ["LANDING_BUCKET"]


def wait_for(source: str, day: str) -> GCSObjectExistenceSensor:
    return GCSObjectExistenceSensor(
        task_id=f"wait_for_{source}", bucket=LANDING, object=f"landing/{source}/dt={day}/delivery=*/_SUCCESS",
        use_glob=True, deferrable=True, poke_interval=120, timeout=timedelta(hours=3).total_seconds(), retries=0,
        execution_timeout=None)


def ingest_files():
    # Runs even when a file is missing or rejected, so that one bad source does not hold up the others.
    return cloud_run_job("ingest_files", "file-ingest", ["--run-id", RUN_ID], outlets=[RAW_FILES],
                         trigger_rule=TriggerRule.ALL_DONE)


# Data must never be more than an hour old. With hourly windows it would be up to 67 minutes old just before the next
# publish, so the default is 30 minutes.
EVERY = int(os.getenv("ORDERS_EVERY_MINUTES", "30"))
MINUTES = "0" if EVERY == 60 else f"*/{EVERY}"

with DAG("orders", schedule=CronDataIntervalTimetable(f"{MINUTES} * * * *", timezone="UTC"), start_date=START,
         catchup=True, max_active_runs=4, default_args=DEFAULTS, tags=["ingest"], doc_md=__doc__):
    # The pool has 4 slots and each job sends 1 request a second, so backfills stay below the API limit of 5.
    cloud_run_job(
        "extract_orders", "orders-extractor",
        ["--logical-date", "{{ data_interval_start.isoformat() }}", "--window-minutes", str(EVERY), "--run-id",
         "orders-{{ data_interval_start.strftime('%Y%m%dt%H%M') }}"],
        pool="orders_api", outlets=[RAW_ORDERS])

with DAG("bootstrap", schedule="@once", start_date=START, max_active_runs=1, default_args=DEFAULTS, tags=["ingest"],
         doc_md="Loads the history before the pipeline start date, in four large windows. Safe to run again."):
    history = START - datetime.fromisoformat(os.environ["SIM_START_DATE"]).replace(tzinfo=UTC)
    files = cloud_run_job("generate_files", "file-generator", ["--lookback-days", str(history.days + 1)])
    files >> ingest_files()
    for n in range(4):
        cloud_run_job(
            f"extract_history_{n}", "orders-extractor",
            ["--logical-date", (START - history * (4 - n) / 4).isoformat(), "--window-minutes",
             str(int(history.total_seconds() / 240)), "--run-id", f"history-{n}"],
            pool="orders_api", outlets=[RAW_ORDERS])

with DAG("backfill_orders", schedule=None, start_date=START, max_active_runs=1, default_args=DEFAULTS, tags=["ingest"],
         doc_md="Extracts any date range again, one window per day, four days at a time.",
         params={"from": Param(type="string", format="date"), "to": Param(type="string", format="date")}):

    @task
    def days(params: dict) -> list[dict]:
        first, last = (datetime.fromisoformat(params[k]).replace(tzinfo=UTC) for k in ("from", "to"))
        found = [first + timedelta(n) for n in range((last - first).days + 1)]
        return [{"container_overrides": [{"args": [
            "--logical-date", d.isoformat(), "--window-minutes", "1440", "--run-id", f"backfill-{d:%Y%m%d}"]}]} for d in found]

    CloudRunExecuteJobOperator.partial(
        task_id="extract_day", project_id=PROJECT, region=REGION, job_name="orders-extractor", deferrable=True,
        pool="orders_api", outlets=[RAW_ORDERS]).expand(overrides=days())

with DAG("daily_files", schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"), start_date=START,
         catchup=False, max_active_runs=1, default_args=DEFAULTS, tags=["ingest"], doc_md=__doc__):
    [wait_for(s, "{{ data_interval_start | ds }}") for s in ("order_items", "customers", "fx_rates")] >> ingest_files()

with DAG("weekly_products", schedule=CronDataIntervalTimetable("0 2 * * 0", timezone="UTC"), start_date=START,
         catchup=False, max_active_runs=1, default_args=DEFAULTS, tags=["ingest"], doc_md=__doc__):
    wait_for("products", "{{ data_interval_end | ds }}") >> ingest_files()

with DAG("late_files", schedule=CronDataIntervalTimetable("20 * * * *", timezone="UTC"), start_date=START,
         catchup=False, max_active_runs=1, default_args=DEFAULTS, tags=["ingest"], doc_md=__doc__):
    ingest_files()
