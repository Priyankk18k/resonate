"""Contents of every simulated file. Pure functions of the settings and the date."""

import csv
import io
import json
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache

import numpy as np
from faker import Faker
from pydantic import BaseModel, ConfigDict, Field

from services.simdata.orders import DAY, SimConfig, epoch, generate_day, launch_prices

REGIONS = ("US", "EU", "UK", "IN")
SEGMENTS = ("retail", "business", "vip")
CATEGORIES = ("Home", "Garden", "Toys", "Books", "Sports", "Electronics")
TIERS = ("bronze", "silver", "gold")
FX_BASE = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012}
# Independent random streams: changing one chaos setting never disturbs the others.
LATE, CORRECTION, TOUCHED, MALFORMED, GAPS, CUSTOMER, CUSTOMER_DAY, PRODUCT, PRODUCT_WEEK, FX, FX_MISSING = range(10, 21)



class FileChaos(BaseModel):
    model_config = ConfigDict(extra="forbid")

    late_rate: float = Field(0.2, ge=0, le=1)
    max_late_hours: int = Field(6, ge=1, le=24)
    correction_rate: float = Field(0.3, ge=0, le=1)
    corrected_line_rate: float = Field(0.01, ge=0, le=1)
    malformed_rate: float = Field(0.0005, ge=0, le=1)
    early_item_rate: float = Field(0.05, ge=0, le=1)  # items for orders of the next day
    missing_item_rate: float = Field(0.001, ge=0, le=1)  # orders whose items never arrive
    orphan_item_rate: float = Field(0.0002, ge=0, le=1)  # items whose order never arrives
    fx_missing_rate: float = Field(0.05, ge=0, le=1)
    fx_missing_hours: int = Field(24, ge=1)
    add_loyalty_tier: bool = False
    rename_unit_price: bool = False


def stream(cfg: SimConfig, name: int, *key: int) -> np.random.Generator:
    return np.random.default_rng([cfg.seed, name, *key])


def day_offset(cfg: SimConfig, day: date) -> int:
    return (day - cfg.start).days


def stamp(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%d %H:%M:%S")


def to_csv(header: list[str], rows) -> bytes:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return out.getvalue().encode()


def correction_day(cfg: SimConfig, chaos: FileChaos, day: date) -> date | None:
    """The date on which a corrected items file for `day` is sent, if there is one."""
    for age in range(1, 8):  # the run for business date B may correct B-1 to B-7
        business = day + timedelta(days=age)
        rng = stream(cfg, CORRECTION, day_offset(cfg, business))
        if rng.random() < chaos.correction_rate and rng.integers(1, 8) == age:
            return business + timedelta(days=1)
    return None


def order_items(cfg: SimConfig, chaos: FileChaos, day: date, kind: str, delivered_at: int) -> bytes:
    """kind: original, corrected (repairs the original) or forced (changes lines on demand)."""
    offset = day_offset(cfg, day)
    today, following = generate_day(cfg, day), generate_day(cfg, day + timedelta(days=1))
    gaps = stream(cfg, GAPS, offset)
    keep = (gaps.random(len(today.created)) >= chaos.missing_item_rate)[today.item_order]
    early_orders = (following.created < epoch(day) + DAY + 2 * 3600) & (
        gaps.random(len(following.created)) < chaos.early_item_rate)
    early = early_orders[following.item_order]

    order_no, line, product, quantity, price, updated = (np.concatenate(pair) for pair in (
        ((today.first_index + today.item_order)[keep], (following.first_index + following.item_order)[early]),
        (today.item_line[keep], following.item_line[early]),
        (today.item_product[keep], following.item_product[early]),
        (today.item_quantity[keep], following.item_quantity[early]),
        (today.item_price_cents[keep], following.item_price_cents[early]),
        (today.created[today.item_order][keep], following.created[following.item_order][early])))

    planned = correction_day(cfg, chaos, day)
    if kind == "forced" or planned:
        rng = stream(cfg, TOUCHED, offset, delivered_at if kind == "forced" else 0)
        touched = rng.random(len(line)) < chaos.corrected_line_rate
        if kind != "corrected":
            by_price = rng.random(len(line)) < 0.5
            price = np.where(touched & by_price, price + 100, price)
            quantity = np.where(touched & ~by_price, quantity + 1, quantity)
        if kind != "original":
            updated = np.where(touched, delivered_at, updated)

    rows = [[f"ORD-{o}", f"ITEM-{i}", f"P{p}", q, f"{c / 100:.2f}", stamp(u)]
            for o, i, p, q, c, u in zip(order_no.tolist(), line.tolist(), product.tolist(), quantity.tolist(),
                                       price.tolist(), updated.tolist(), strict=True)]
    for i in range(round(len(rows) * chaos.orphan_item_rate)):
        rows.append([f"ORD-9{day:%Y%m%d}{i:04d}", "ITEM-1", "P1", 1, "10.00", stamp(epoch(day))])

    price_column = "price" if chaos.rename_unit_price else "unit_price"
    text = to_csv(["order_id", "item_id", "product_id", "quantity", price_column, "updated_at"], rows).decode()
    lines = text.splitlines()
    rng = stream(cfg, MALFORMED, offset)
    for n in np.flatnonzero(rng.random(len(rows)) < chaos.malformed_rate) + 1:
        cells = lines[n].split(",")
        lines[n] = (",".join([*cells[:3], "abc", *cells[4:]]), '"' + lines[n], ",".join(cells[:4]))[rng.integers(3)]
    return ("\n".join(lines) + "\n").encode()


@lru_cache(maxsize=2)
def vocabulary(seed: int) -> dict[str, list[str]]:
    fake = Faker("en_US")
    fake.seed_instance(seed)
    return {"first": [fake.first_name() for _ in range(500)], "last": [fake.last_name() for _ in range(1000)],
            "street": [fake.street_name() for _ in range(1000)], "city": [fake.city() for _ in range(500)]}


def customers(cfg: SimConfig, chaos: FileChaos, day: date) -> bytes:
    """Full snapshot at the end of `day`. New customers show up 1 to 5 days after their first orders."""
    offset = day_offset(cfg, day)
    size = cfg.customers_on(offset)
    # Fixed-size blocks keep each customer's details stable as the customer base grows.
    blocks = [stream(cfg, CUSTOMER, b).random((10_000, 10)) for b in range(size // 10_000 + 1)]
    u = np.concatenate(blocks)[:size]
    joined = np.maximum(0, (np.arange(size) - cfg.customers) // max(1, cfg.new_customers_per_day) + 1)
    visible = (joined == 0) | (joined + 1 + (u[:, 0] * 5).astype(int) <= offset)
    region = (u[:, 1] * len(REGIONS)).astype(int)
    segment = np.searchsorted([0.75, 0.95], u[:, 2], side="right")
    consent = u[:, 3] < 0.6
    updated = epoch(cfg.start) + np.where(joined > 0, joined * DAY, -(u[:, 4] * 365 * DAY)).astype(np.int64)
    for d in range(1, offset + 1):
        rng, pool = stream(cfg, CUSTOMER_DAY, d), cfg.customers_on(d - 1)
        changed = rng.choice(pool, round(pool * 0.005), replace=False)
        half = len(changed) // 2
        region[changed[:half]] = (region[changed[:half]] + rng.integers(1, 4, half)) % len(REGIONS)
        consent[changed[half:]] ^= True
        updated[changed] = epoch(cfg.start) + d * DAY + rng.integers(0, DAY, len(changed))

    v = vocabulary(cfg.seed)
    names = {k: (u[:, 5 + i] * len(words)).astype(int).tolist() for i, (k, words) in enumerate(v.items())}
    number, phone = (u[:, 9] * 9999).astype(int) + 1, (u[:, 0] * 10**7).astype(int)
    header = ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent"]
    header += ["loyalty_tier"] if chaos.add_loyalty_tier else []

    def rows():
        for i in np.flatnonzero(visible).tolist():
            first, last = v["first"][names["first"][i]], v["last"][names["last"][i]]
            tier = [TIERS[i % 3]] if chaos.add_loyalty_tier else []
            # example.com and area code 555 can never belong to a real person.
            yield [f"CUST-{i}", f"{first} {last}", f"{first}.{last}.{i}@example.com".lower(),
                   f"+1-555-{phone[i] // 10_000:03d}-{phone[i] % 10_000:04d}",
                   f"{number[i]} {v['street'][names['street'][i]]}, {v['city'][names['city'][i]]}",
                   REGIONS[region[i]], SEGMENTS[segment[i]], "Y" if consent[i] else "N", *tier, stamp(updated[i])]

    return to_csv([*header, "updated_at"], rows())


def products(cfg: SimConfig, day: date) -> bytes:
    """Weekly catalog. Products launched since the last catalog are already on sale."""
    offset = day_offset(cfg, day)
    size = cfg.products_on(max(0, offset - 1))
    price = launch_prices(cfg.seed)[1:size + 1].copy()
    category = stream(cfg, PRODUCT).integers(0, len(CATEGORIES), 100_000)[:size]
    joined = np.maximum(0, (np.arange(size) - cfg.products) // max(1, cfg.new_products_per_day) + 1)
    updated = epoch(cfg.start) + joined * DAY
    for week in range(1, offset // 7 + 1):
        rng, pool = stream(cfg, PRODUCT_WEEK, week), cfg.products_on(week * 7 - 7)
        changed = rng.choice(pool, round(pool * 0.03), replace=False)
        split = len(changed) * 2 // 3
        price[changed[:split]] = np.maximum(199, price[changed[:split]] * rng.integers(80, 121, split) // 100)
        category[changed[split:]] = (category[changed[split:]] + 1) % len(CATEGORIES)
        updated[changed] = epoch(cfg.start) + week * 7 * DAY - rng.integers(1, DAY, len(changed))
    return to_csv(["product_id", "product_name", "category", "list_price", "updated_at"], (
        [f"P{i + 1}", f"Product {i + 1}", CATEGORIES[category[i]], f"{price[i] / 100:.2f}", stamp(updated[i])]
        for i in range(size)))


def fx_rates(cfg: SimConfig, day: date) -> bytes:
    rng = stream(cfg, FX, day_offset(cfg, day))
    rates = {c: round(r * (1 if c == "USD" else rng.uniform(0.98, 1.02)), 6) for c, r in FX_BASE.items()}
    return json.dumps({"date": day.isoformat(), "base": "USD", "rates": rates}, indent=1).encode()
