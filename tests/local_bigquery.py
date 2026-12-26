"""Runs the BigQuery scripts on DuckDB, so their logic can be tested without a cloud project.

This does not prove that BigQuery accepts the syntax, permissions or options. A dry run in the project does that.
"""

import re

import duckdb
import sqlglot
from sqlglot import exp

from warehouse.tables import SQL, ddl, entries


class AssertionFailed(Exception):
    pass


def literal(kind: str, value) -> str:
    if kind.startswith("["):
        return f"CAST([{', '.join(literal(kind.strip('[]'), v) for v in value)}] AS ARRAY<{kind.strip('[]')}>)"
    return str(value) if kind == "INT64" else f"CAST('{value}' AS {kind})"


class LocalBigQuery:
    def __init__(self):
        self.db = duckdb.connect()
        self.db.execute("SET TimeZone = 'UTC'")
        for schema in sorted({n.split(".")[0] for n in entries()}):
            self.db.execute(f"CREATE SCHEMA {schema}")
        for name in entries():
            self.db.execute(self.translate(ddl(name)))

    @staticmethod
    def translate(sql: str) -> str:
        tree = sqlglot.parse_one(sql, read="bigquery")
        for node in tree.find_all(exp.DataType):  # BigQuery NUMERIC keeps 9 decimals
            if node.this == exp.DataType.Type.DECIMAL and not node.expressions:
                node.replace(exp.DataType.build("DECIMAL(38,9)", dialect="duckdb"))
        return tree.sql(dialect="duckdb")

    def query(self, sql: str) -> list[dict]:
        result = self.db.execute(self.translate(sql))
        names = [c[0] for c in result.description]
        return [dict(zip(names, row, strict=True)) for row in result.fetchall()]

    def api(self, sql: str, params: dict[str, tuple]) -> list[dict]:
        """Same signature as services.common.bq.Query."""
        for name, (kind, value) in params.items():
            sql = re.sub(rf"@{name}\b", lambda _, k=kind, v=value: literal(k, v), sql)
        return self.query(sql)

    def script(self, file: str, params: dict[str, tuple]) -> None:
        text = re.sub(r"--[^\n]*", "", (SQL / file).read_text())
        for name, (kind, value) in params.items():
            text = re.sub(rf"@{name}\b", lambda _, k=kind, v=value: literal(k, v), text)
        variables: dict[str, str] = {}
        try:
            for statement in filter(None, (s.strip() for s in text.split(";"))):
                for name, value in variables.items():
                    statement = re.sub(rf"UNNEST\({name}\)|ARRAY_LENGTH\({name}\)",
                                       lambda m, n=name, v=value: m[0].replace(n, v), statement)
                if statement.startswith("DECLARE"):
                    continue
                if statement in ("BEGIN TRANSACTION", "COMMIT TRANSACTION"):
                    self.db.execute(statement.split()[0])
                elif m := re.match(r"SET (\w+) = \((.*)\)$", statement, re.DOTALL):
                    values = next(iter(self.query(m[2])[0].values()))
                    variables[m[1]] = literal("[DATE]", values or [])
                elif m := re.match(r"ASSERT (.*) AS '([^']*)'$", statement, re.DOTALL):
                    if not next(iter(self.query(f"SELECT {m[1]}")[0].values())):
                        raise AssertionFailed(m[2])
                else:
                    self.db.execute(self.translate(statement))
        except Exception:
            try:
                self.db.execute("ROLLBACK")
            except duckdb.TransactionException:
                pass
            raise

    def insert(self, table: str, *rows: dict) -> None:
        for row in rows:
            self.db.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
                            list(row.values()))

    def load(self, table: str, files: list[str]) -> None:
        columns = ", ".join(entries()[table]["columns"])
        self.db.execute(f"DELETE FROM {table}")
        self.db.execute(f"INSERT INTO {table} ({columns}) SELECT {columns} FROM "
                        "read_parquet($files, hive_partitioning = true)", {"files": files})
