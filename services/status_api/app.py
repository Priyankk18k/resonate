"""status-api: tells consumers whether a date is final and how fresh a dataset is.

Every value comes from the ops tables that the pipeline writes when it publishes.
Cloud Run IAM decides who may call it.
"""

from datetime import date, datetime
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from services.common.bq import Query, connect

PARTITION = """
SELECT dataset, partition_date, status, status_reason, refreshed_at, row_count, dq_result, run_id, revision
FROM ops.partition_status WHERE dataset = @dataset AND partition_date = @day
"""
WARNINGS = "SELECT check_name FROM ops.dq_results WHERE run_id = @run_id AND NOT passed ORDER BY check_name"
FRESHNESS = """
SELECT MAX(refreshed_at) AS refreshed_at, MAX(processed_at) AS data_as_of, MAX(partition_date) AS latest_partition,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(processed_at), MINUTE) AS minutes_behind
FROM ops.partition_status WHERE dataset = @dataset
"""


class DataQuality(BaseModel):
    result: str
    failed_checks: list[str]


class Partition(BaseModel):
    dataset: str
    partition_date: date
    status: Literal["PROVISIONAL", "FINAL"]
    status_reason: str
    last_refreshed_at: datetime
    row_count: int
    data_quality: DataQuality
    run_id: str
    revision: int


class Freshness(BaseModel):
    dataset: str
    last_refreshed_at: datetime
    data_as_of: datetime
    minutes_behind: int
    latest_partition: date


def create_app(query: Query) -> FastAPI:
    app = FastAPI(title="Data status API", version="1.0.0")

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/v1/datasets/{name}/partitions/{day}")
    def partition(name: str, day: date) -> Partition:
        rows = query(PARTITION, {"dataset": ("STRING", name), "day": ("DATE", day)})
        if not rows:
            raise HTTPException(404, "this dataset has no published data for this date")
        row = rows[0]
        failed = query(WARNINGS, {"run_id": ("STRING", row["run_id"])})
        quality = DataQuality(result=row["dq_result"], failed_checks=[r["check_name"] for r in failed])
        return Partition(**row, last_refreshed_at=row["refreshed_at"], data_quality=quality)

    @app.get("/v1/datasets/{name}/freshness")
    def freshness(name: str) -> Freshness:
        row = query(FRESHNESS, {"dataset": ("STRING", name)})[0]
        if row["refreshed_at"] is None:
            raise HTTPException(404, "unknown dataset")
        return Freshness(dataset=name, last_refreshed_at=row["refreshed_at"], **row)

    return app


def from_env() -> FastAPI:
    return create_app(connect())
