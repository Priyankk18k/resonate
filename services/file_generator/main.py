"""Delivers simulated files. Scheduled hourly: each run sends whatever is due and not yet sent.

landing/order_items/dt=2026-12-01/delivery=20261202T020000Z/order_items.csv
                                                           /_SUCCESS   row count and checksum, written last

dt is the business date. Items, customers and FX rates for a day are due at 02:00 UTC on the next day.
The product catalog is due at 02:00 UTC on Sundays, with that Sunday as its dt.
"""

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from services.common import logs
from services.common.storage import AlreadyExists, Store, open_store
from services.file_generator import files
from services.file_generator.files import FileChaos
from services.simdata.orders import DAY, SimConfig, epoch

log = logging.getLogger("file-generator")
SOURCES = ("order_items", "customers", "products", "fx_rates")
DUE = 2 * 3600


@dataclass(frozen=True)
class Delivery:
    source: str
    day: date
    at: int
    kind: str = "original"

    @property
    def folder(self) -> str:
        return f"landing/{self.source}/dt={self.day}"

    @property
    def path(self) -> str:
        return f"{self.folder}/delivery={datetime.fromtimestamp(self.at, UTC):%Y%m%dT%H%M%SZ}"

    @property
    def filename(self) -> str:
        return f"{self.source}.{'json' if self.source == 'fx_rates' else 'csv'}"


def plan(cfg: SimConfig, chaos: FileChaos, now: int, lookback_days: int) -> list[Delivery]:
    """Every delivery due by now, oldest first."""
    today = datetime.fromtimestamp(now, UTC).date()
    found = []
    for back in range(lookback_days + 9):  # 9 extra days so that a correction finds its original
        day = today - timedelta(days=back)
        if day < cfg.start:
            break
        offset, due = files.day_offset(cfg, day), epoch(day) + DAY + DUE
        late, missing = files.stream(cfg, files.LATE, offset), files.stream(cfg, files.FX_MISSING, offset)
        delay = int(late.integers(1, chaos.max_late_hours + 1)) if late.random() < chaos.late_rate else 0
        fx_delay = chaos.fx_missing_hours if missing.random() < chaos.fx_missing_rate else 0
        found += [Delivery("order_items", day, due + delay * 3600), Delivery("customers", day, due),
                  Delivery("fx_rates", day, due + fx_delay * 3600)]
        if day.weekday() == 6:
            found.append(Delivery("products", day, epoch(day) + DUE))
        if resent := files.correction_day(cfg, chaos, day):
            found.append(Delivery("order_items", day, epoch(resent) + DUE, "corrected"))
    earliest = now - lookback_days * DAY
    return sorted((d for d in found if earliest <= d.at <= now), key=lambda d: (d.at, d.source))


def render(cfg: SimConfig, chaos: FileChaos, d: Delivery) -> bytes:
    match d.source:
        case "order_items":
            return files.order_items(cfg, chaos, d.day, d.kind, d.at)
        case "customers":
            return files.customers(cfg, chaos, d.day)
        case "products":
            return files.products(cfg, d.day)
        case _:
            return files.fx_rates(cfg, d.day)


def deliver(store: Store, cfg: SimConfig, chaos: FileChaos, d: Delivery) -> bool:
    # An original is sent once, even if its delay settings change later.
    where = d.folder if d.kind == "original" else d.path
    if any(p.endswith("/_SUCCESS") for p in store.list(f"{where}/")):
        return False
    body = render(cfg, chaos, d)
    rows = 1 if d.source == "fx_rates" else body.count(b"\n") - 1
    marker = {"source": d.source, "date": d.day, "file": d.filename, "row_count": rows,
              "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
    store.replace(f"{d.path}/{d.filename}", body)  # each write is atomic; readers wait for the marker
    try:
        store.create(f"{d.path}/_SUCCESS", json.dumps(marker, default=str).encode())
    except AlreadyExists:
        log.warning("another run delivered this file first", extra={"fields": {"path": d.path}})
        return False
    log.info("delivered", extra={"fields": {**marker, "path": d.path, "kind": d.kind}})
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--now", type=datetime.fromisoformat, help="pretend it is this time (with a timezone)")
    parser.add_argument("--lookback-days", type=int, default=8, help="use 60 to create the full history")
    parser.add_argument("--chaos", type=json.loads, default={}, help='JSON overrides, e.g. {"malformed_rate": 0.05}')
    parser.add_argument("--force", choices=SOURCES, help="send this file again now, with --date")
    parser.add_argument("--date", type=date.fromisoformat, help="business date for --force")
    parser.add_argument("--correct", action="store_true", help="with --force order_items: change some lines")
    args = parser.parse_args(argv)
    if bool(args.force) != bool(args.date) or (args.correct and args.force != "order_items"):
        parser.error("--force needs --date, and --correct needs --force order_items")
    if args.now and not args.now.tzinfo:
        parser.error("--now needs a timezone")
    logs.configure("file-generator", run_id=os.getenv("CLOUD_RUN_EXECUTION", "local"))
    try:
        cfg = SimConfig(seed=int(os.getenv("SIM_SEED", "42")), start=date.fromisoformat(os.environ["SIM_START_DATE"]),
                        orders_per_day=int(os.getenv("SIM_ORDERS_PER_DAY", "17000")))
        chaos = FileChaos.model_validate(json.loads(os.getenv("FILE_CHAOS", "{}")) | args.chaos)
        store = open_store(os.environ["LANDING_STORE"])
        now = int(args.now.timestamp() if args.now else time.time())
        if args.force:
            todo = [Delivery(args.force, args.date, now, "forced" if args.correct else "resent")]
        else:
            todo = plan(cfg, chaos, now, args.lookback_days)
        sent = sum(deliver(store, cfg, chaos, d) for d in todo)
        log.info("finished", extra={"fields": {"due": len(todo), "sent": sent}})
        return 0
    except Exception:
        log.exception("file generation failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
