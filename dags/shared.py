"""Settings and building blocks shared by all DAGs. Settings come from the environment."""

import logging
import os
from datetime import UTC, datetime, timedelta

import requests
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import Asset
from google.cloud import logging as cloud_logging

log = logging.getLogger(__name__)

PROJECT = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
START = datetime.fromisoformat(os.environ["PIPELINE_START_DATE"]).replace(tzinfo=UTC)
RUN_ID = "{{ dag.dag_id }}-{{ dag_run.run_after.strftime('%Y%m%dt%H%M%S') }}"

RAW_ORDERS = Asset("raw_orders", uri=f"gs://{os.environ['RAW_BUCKET']}/raw/orders")
RAW_FILES = Asset("raw_files", uri=f"gs://{os.environ['RAW_BUCKET']}/raw/files")


def event(kind: str, **fields) -> None:
    """Structured log entry. The dashboard and the alert policies are built on these (infra/monitoring.tf)."""
    cloud_logging.Client(project=PROJECT).logger("pipeline").log_struct(
        {"event": kind, **fields}, severity="ERROR" if kind == "task_failed" else "INFO")


def alert(context: dict) -> None:
    """Writes an event, which sends an email, and posts to a chat webhook if there is one."""
    ti, run = context["ti"], context["dag_run"]
    event("task_failed", dag=ti.dag_id, task=ti.task_id, run_id=run.run_id, date=str(run.logical_date or run.run_after),
          error=str(context.get("exception"))[:500], log_url=ti.log_url)
    text = (f"Pipeline failure\nDAG: {ti.dag_id}\nTask: {ti.task_id}\nRun: {run.run_id}\n"
            f"Date: {run.logical_date or run.run_after}\nError: {str(context.get('exception'))[:500]}\nLog: {ti.log_url}")
    log.error(text)
    if (url := os.getenv("ALERT_WEBHOOK_URL", "")).startswith("https://"):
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
