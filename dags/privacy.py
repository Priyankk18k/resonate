"""Deletes one customer from every layer. Trigger it by hand with a request ID (see docs/runbook.md).

A publish that started before the erasure may still carry the customer, so the check waits until it has finished.
"""

from airflow.sdk import DAG, Param, task
from shared import DEFAULTS, START, cloud_run_job

with DAG("erase_customer", schedule=None, start_date=START, max_active_runs=1, default_args=DEFAULTS,
         tags=["privacy"], doc_md=__doc__, params={"request_id": Param(type="string", pattern=r"^[\w-]+$")}):

    @task.sensor(mode="reschedule", poke_interval=60, timeout=3 * 3600, execution_timeout=None)
    def wait_for_running_publish(ti=None) -> bool:
        return ti.get_dr_count("process_data", states=["running"]) == 0

    request = ["--request-id", "{{ params.request_id }}"]
    erase = cloud_run_job("erase", "customer-erasure", request)
    erase >> wait_for_running_publish() >> cloud_run_job("verify", "customer-erasure", [*request, "--verify"])
