from datetime import UTC, date, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from services.status_api.app import create_app
from tests.local_bigquery import LocalBigQuery

NOW = datetime.now(UTC)


@pytest.fixture
def client():
    bq = LocalBigQuery()
    for day, status, minutes in ((1, "FINAL", 600), (2, "PROVISIONAL", 45)):
        bq.insert("ops.partition_status", {
            "dataset": "fact_orders", "partition_date": date(2026, 12, day), "status": status, "status_reason": "why",
            "row_count": day * 100, "dq_result": "passed_with_warnings", "run_id": f"r{day}", "revision": day,
            "processed_at": NOW - timedelta(minutes=minutes), "refreshed_at": NOW - timedelta(minutes=minutes - 5)})
    bq.insert("ops.dq_results", {"run_id": "r2", "check_name": "missing_fx", "passed": False},
              {"run_id": "r2", "check_name": "orders_unique", "passed": True})
    return TestClient(create_app(bq.api))


def test_partition_status_comes_from_pipeline_metadata(client):
    first, second = (client.get(f"/v1/datasets/fact_orders/partitions/2026-12-0{d}").json() for d in (1, 2))
    assert (first["status"], first["run_id"], first["data_quality"]["failed_checks"]) == ("FINAL", "r1", [])
    assert (second["status"], second["row_count"], second["revision"]) == ("PROVISIONAL", 200, 2)
    assert second["data_quality"] == {"result": "passed_with_warnings", "failed_checks": ["missing_fx"]}


def test_freshness(client):
    body = client.get("/v1/datasets/fact_orders/freshness").json()
    assert body["minutes_behind"] in (45, 46) and body["latest_partition"] == "2026-12-02"


@pytest.mark.parametrize("path,code", [
    ("/v1/datasets/fact_orders/partitions/2026-12-03", 404), ("/v1/datasets/nope/freshness", 404),
    ("/v1/datasets/fact_orders/partitions/yesterday", 422), ("/health", 200)])
def test_other_answers(client, path, code):
    assert client.get(path).status_code == code
