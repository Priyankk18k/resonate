from datetime import date

from services.common.storage import LocalStore
from services.file_generator.files import FileChaos
from services.file_generator.main import Delivery, deliver
from services.file_ingest.main import ingest
from services.simdata.orders import SimConfig, epoch

CFG = SimConfig(start=date(2026, 11, 1), orders_per_day=20, customers=50, products=10)
DAY = date(2026, 11, 8)


def test_good_files_are_accepted_and_bad_ones_reported_once(tmp_path):
    landing, raw = LocalStore(tmp_path / "landing"), LocalStore(tmp_path / "raw")
    for source in ("customers", "products", "fx_rates"):
        deliver(landing, CFG, FileChaos(add_loyalty_tier=True), Delivery(source, DAY, epoch(DAY)))
    deliver(landing, CFG, FileChaos(rename_unit_price=True), Delivery("order_items", DAY, epoch(DAY)))
    damaged = Delivery("products", DAY, epoch(DAY) + 60, "resent")
    deliver(landing, CFG, FileChaos(), damaged)
    landing.replace(f"{damaged.path}/products.csv", b"product_id\nP1\n")

    accepted, problems = ingest(landing, raw, "r1")
    assert accepted == 3 and len(problems) == 2
    assert any("order_items" in p and "unit_price" in p for p in problems)
    assert not raw.list("raw/order_items")
    assert ingest(landing, raw, "r1") == (0, problems)  # a retry still fails
    assert ingest(landing, raw, "r2") == (0, [])
