"""Loads data contracts and detects schema drift before any data is processed."""

import os
from pathlib import Path

import yaml

FOLDER = Path(os.getenv("CONTRACTS_DIR", Path(__file__).parents[2] / "contracts"))


class BreakingSchemaChange(Exception):
    pass


def load(source: str) -> dict:
    return yaml.safe_load((FOLDER / f"{source}.yaml").read_text())


def check_columns(contract: dict, actual: list[str]) -> list[str]:
    """Returns new columns, which are allowed. Raises if a required column is missing."""
    source, expected = contract["source"], contract["columns"]
    repeated = sorted({c for c in actual if actual.count(c) > 1})
    missing = [c for c, rule in expected.items() if rule.get("required") and c not in actual]
    added = [c for c in actual if c not in expected]
    if missing or repeated:
        raise BreakingSchemaChange(
            f"source '{source}': missing columns {missing}, repeated columns {repeated}, unexpected columns {added}")
    return added
