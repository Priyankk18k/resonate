import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")
ROOT = Path(__file__).parents[2]
NAMES = ("PROJECT_ID", "REGION", "BQ_LOCATION", "LANDING_BUCKET", "RAW_BUCKET", "PROCESSED_BUCKET", "VAULT_BUCKET",
         "QUARANTINE_BUCKET", "SPARK_CODE", "SPARK_SERVICE_ACCOUNT", "VAULT_SERVICE_ACCOUNT", "TOKEN_KEY_SECRET", "SUBNET")


@pytest.fixture(scope="module")
def dags():
    os.environ.update({n: "test" for n in NAMES}, PIPELINE_START_DATE="2026-12-01", SIM_START_DATE="2026-10-02")
    sys.path[:0] = [str(ROOT), str(ROOT / "dags")]
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(str(ROOT / "dags"))
    assert not bag.import_errors
    return bag.dags


def test_every_task_has_retries_timeouts_and_alerts(dags):
    assert set(dags) == {"orders", "bootstrap", "backfill_orders", "freshness",
                         "daily_files", "weekly_products", "late_files", "process_data", "daily_close",
                         "erase_customer"}
    for dag in dags.values():
        for t in dag.tasks:
            assert t.on_failure_callback, t.task_id
            assert t.execution_timeout or t.timeout, t.task_id
            assert t.retries or t.task_id == "gate" or t.task_id.startswith("wait_for"), t.task_id


def test_nothing_is_published_before_the_quality_gate(dags):
    process = dags["process_data"]
    assert process.max_active_runs == 1
    assert "gate" in process.get_task("publish").get_flat_relative_ids(upstream=True)
    assert "publish" in process.get_task("marts").get_flat_relative_ids(upstream=True)


def test_plan_turns_a_spark_run_into_bigquery_jobs(dags):
    from publish import load_plan, spark_job

    manifest = {"run_id": "r", "processed_at": "2026-12-01T00:00:00+00:00", "order_dates": ["2026-11-30"],
                "outputs": {t: f"gs://b/{t}/run=r" for t in ("orders", "order_lines")},
                "batches": [{"source": "customers", "batch": "b1", "rows": 5, "bad": 0}]}
    plan = load_plan(manifest)
    assert {k: len(v) for k, v in plan.items()} == {
        "staging": 4, "gate": 1, "publish": 1, "marts": 7, "vault_load": 1, "vault_merge": 1}
    args = spark_job("r", {"from": "2026-12-01", "to": None})["args"]
    assert {"--from=2026-12-01", "--to=2026-12-01", "--rebuild"} <= set(args)
