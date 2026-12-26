"""Small parameterised BigQuery queries for the APIs."""

import os
from collections.abc import Callable

# Takes SQL and {name: (BigQuery type, value)}, returns rows as dictionaries.
Query = Callable[[str, dict[str, tuple[str, object]]], list[dict]]


def connect(max_bytes: int = 1_000_000_000) -> Query:
    from google.cloud import bigquery

    client = bigquery.Client(project=os.environ["PROJECT_ID"], location=os.environ["BQ_LOCATION"])

    def query(sql: str, params: dict[str, tuple[str, object]]) -> list[dict]:
        config = bigquery.QueryJobConfig(
            maximum_bytes_billed=max_bytes, use_query_cache=False,
            query_parameters=[bigquery.ScalarQueryParameter(n, kind, value) for n, (kind, value) in params.items()])
        return [dict(row) for row in client.query(sql, job_config=config).result(timeout=30)]

    return query
