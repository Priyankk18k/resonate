"""Settings and building blocks shared by all DAGs. Settings come from the environment."""

import logging
import os
from datetime import UTC, datetime, timedelta

import requests
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import Asset

log = logging.getLogger(__name__)

PROJECT = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
START = datetime.fromisoformat(os.environ["PIPELINE_START_DATE"]).replace(tzinfo=UTC)
RUN_ID = "{{ dag.dag_id }}-{{ dag_run.run_after.strftime('%Y%m%dt%H%M%S') }}"

RAW_ORDERS = Asset("raw_orders", uri=f"gs://{os.environ['RAW_BUCKET']}/raw/orders")
RAW_FILES = Asset("raw_files", uri=f"gs://{os.environ['RAW_BUCKET']}/raw/files")


def alert(context: dict) -> None:
    """Posts to a chat webhook (Slack and Google Chat both accept this format)."""
    ti, run = context["ti"], context["dag_run"]
    text = (f"Pipeline failure\nDAG: {ti.dag_id}\nTask: {ti.task_id}\nRun: {run.run_id}\n"
            f"Date: {run.logical_date or run.run_after}\nError: {str(context.get('exception'))[:500]}\nLog: {ti.log_url}")
    log.error(text)
    if url := os.getenv("ALERT_WEBHOOK_URL"):
        requests.post(url, json={"text": text}, timeout=10).raise_for_status()


DEFAULTS = {
    "owner": "data-platform-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": alert,
}


def cloud_run_job(task_id: str, job: str, args: list[str], **kwargs) -> CloudRunExecuteJobOperator:
    return CloudRunExecuteJobOperator(
        task_id=task_id, project_id=PROJECT, region=REGION, job_name=job, deferrable=True,
        overrides={"container_overrides": [{"args": args}]}, **kwargs)
