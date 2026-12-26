"""Creates or updates every warehouse table and view from sql/tables.yaml. Safe to run again."""

import os
from pathlib import Path

import yaml

SQL = Path(os.getenv("SQL_DIR", Path(__file__).parents[1] / "sql"))
CATALOG = yaml.safe_load((SQL / "tables.yaml").read_text())
TAGGED = ("pii", "restricted")


def entries() -> dict[str, dict]:
    return CATALOG["tables"] | CATALOG["views"]


def column(name: str) -> tuple[str, str, str]:
    """Type, classification and description."""
    kind, classification, *description = CATALOG["columns"][name]
    return kind, classification, ", ".join(description)


def view_sql(name: str) -> str:
    return (SQL / "views" / f"{name.split('.')[1]}.sql").read_text()


def ddl(name: str) -> str:
    if name in CATALOG["views"]:
        return f"CREATE OR REPLACE VIEW {name} AS\n{view_sql(name)}"
    columns = ", ".join(f"{c} {column(c)[0]}" for c in CATALOG["tables"][name]["columns"])
    return f"CREATE TABLE IF NOT EXISTS {name} ({columns})"


def classification(table: dict) -> str:
    found = {column(c)[1] for c in table["columns"]}
    return next(level for level in ("pii", "restricted", "pseudonymous", "internal") if level in found)


def apply(client, policy_tags: dict[str, str]) -> None:
    """policy_tags maps "pii" and "restricted" to policy tag resource names."""
    from google.cloud import bigquery

    if missing := set(TAGGED) - policy_tags.keys():
        raise ValueError(f"no policy tag given for {sorted(missing)}")
    for name, spec in entries().items():
        is_view = name in CATALOG["views"]
        fields = []
        for c in spec["columns"]:
            kind, level, description = column(c)
            tag = bigquery.PolicyTagList([policy_tags[level]]) if level in TAGGED and not is_view else None
            fields.append(bigquery.SchemaField(c, kind, description=description, policy_tags=tag))
        table = bigquery.Table(f"{client.project}.{name}", schema=None if is_view else fields)
        if is_view:
            table.view_query = view_sql(name)
        elif "partition" in spec:
            table.time_partitioning = bigquery.TimePartitioning(field=spec["partition"])
        if "cluster" in spec:
            table.clustering_fields = spec["cluster"]
        client.create_table(table, exists_ok=True)
        table.schema = fields
        table.description = f"{spec['description']}. Grain: {spec['grain']}."
        table.labels = {"owner": spec["owner"], "classification": classification(spec)}
        client.update_table(table, ["schema", "description", "labels", *(["view_query"] if is_view else [])])
