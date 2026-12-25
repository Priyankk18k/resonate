import pytest

from services.common import contracts

ALL = sorted(p.stem for p in contracts.FOLDER.glob("*.yaml"))


def test_there_is_one_contract_per_source():
    assert ALL == ["customers", "fx_rates", "order_items", "orders", "products"]


@pytest.mark.parametrize("name", ALL)
def test_contract_is_complete(name):
    c = contracts.load(name)
    assert c["source"] == name
    assert all(c[k] for k in ("description", "owner", "format", "frequency", "cut_off", "key", "columns"))
    assert 0 <= c["quality"]["max_bad_row_fraction"] < 0.05
    assert set(c["key"]) <= set(c["columns"])
    assert all(r["type"] and r["classification"] in {"internal", "confidential", "pii"} for r in c["columns"].values())


def test_new_column_is_allowed_and_reported():
    c = contracts.load("customers")
    assert contracts.check_columns(c, [*c["columns"], "loyalty_tier"]) == ["loyalty_tier"]


def test_renamed_column_is_blocked_and_named():
    c = contracts.load("order_items")
    renamed = ["price" if n == "unit_price" else n for n in c["columns"]]
    with pytest.raises(contracts.BreakingSchemaChange, match=r"'order_items'.*unit_price.*price"):
        contracts.check_columns(c, renamed)
