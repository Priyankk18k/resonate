"""One deletion request on a real local lake and warehouse."""

import pytest

from services.common.storage import LocalStore
from services.common.tokens import customer_token
from services.customer_erasure.main import STORES, Erasure
from tests.lake import DAYS, KEY, Lake
from tests.local_bigquery import LocalBigQuery
from tests.spark.conftest import spark  # noqa: F401
from tests.spark.test_warehouse import publish

TOTALS = "SELECT region_at_order, COUNT(*) AS n, SUM(order_total_usd) AS usd FROM curated.fact_orders GROUP BY 1 ORDER BY 1"


def traces(root, customer, token):
    """Every file that still mentions the customer, whatever its format."""
    import pyarrow.parquet as pq

    found = []
    for p in (p for p in root.rglob("*") if p.is_file() and p.suffix != ".crc" and "erased" not in p.parts):
        text = str(pq.ParquetFile(p).read().to_pydict()) if p.suffix == ".parquet" else p.read_text()
        if f"{customer}'" in text or f'{customer}"' in text or f"{customer}," in text or token in text:
            found.append(p)
    return found


def test_deleted_customer_is_gone_everywhere_and_stays_gone(tmp_path, spark):  # noqa: F811
    lake, bq = Lake(tmp_path, spark), LocalBigQuery()
    for d in DAYS[:2]:
        lake.day(d)
    publish(bq, lake.job("r1").run(), lake)
    totals = bq.query(TOTALS)
    buyers = {r["customer_token"] for r in bq.query(
        "SELECT customer_token FROM curated.fact_orders WHERE customer_status = 'known'")}
    customer, token = next((c, t) for c in (f"CUST-{n}" for n in range(1, 500))
                           if (t := customer_token(KEY, c)) in buyers)
    assert len(traces(tmp_path, customer, token)) > 5

    for crc in tmp_path.rglob("*.crc"):  # Hadoop checksums, which exist only on a local disk
        crc.unlink()
    stores = {name: LocalStore(tmp_path / name) for name in STORES}
    stores["vault"].replace("erasure-requests/REQ-1", customer.encode() + b"\n")
    found = Erasure(stores, bq.api, KEY, "REQ-1").run()
    assert found["raw/raw/orders"] and found["raw/raw/customers"] and found["curated.fact_orders"]
    Erasure(stores, bq.api, KEY, "REQ-1").run(verify=True)
    assert traces(tmp_path, customer, token) == []
    assert bq.query(TOTALS) == totals
    evidence = bq.query("SELECT step, SUM(found) AS n FROM audit.erasures GROUP BY 1 ORDER BY 1")
    assert evidence[0]["n"] > 0 and evidence[1] == {"step": "verify", "n": 0}

    assert lake.job("idle").run()["cleaned"] == 0  # the edited files do not look new
    publish(bq, lake.job("replay").run(reprocess=True, rebuild=True), lake)
    assert bq.query(TOTALS) == totals  # a replay from raw gives the same numbers

    lake.day(DAYS[2])  # the source still sends the customer
    publish(bq, lake.job("r3").run(), lake)
    for table in ("fact_orders", "dim_customer"):
        assert not bq.query(f"SELECT 1 FROM curated.{table} WHERE customer_token = '{token}'")
    assert token not in str(spark.read.parquet(f"{tmp_path}/vault/customers").select("customer_token").collect())


def test_a_bad_request_changes_nothing(tmp_path):
    stores = {name: LocalStore(tmp_path / name) for name in STORES}
    with pytest.raises(ValueError, match="must hold a customer ID"):
        Erasure(stores, None, KEY, "REQ-2")
