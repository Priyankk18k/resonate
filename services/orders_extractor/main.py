"""Command line entry point for the Cloud Run job."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta

import httpx

from services.common import logs
from services.common.storage import open_store
from services.orders_extractor.client import OrdersClient, Pacer, RetryPolicy
from services.orders_extractor.extract import Extractor, Window

log = logging.getLogger("orders-extractor")


def timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return parsed


def wait_until_settled(window: Window, settle: float, clock=time.time, sleep=time.sleep) -> None:
    """The API publishes changes with a short delay, so reading too early would leave a gap."""
    delay = window.end.timestamp() + settle - clock()
    if delay > 900:
        raise ValueError(f"window {window.id} has not ended yet")
    if delay > 0:
        sleep(delay)


def kill_after(limit: int):
    """Fault injection for the kill-and-rerun demonstration."""
    def hook(page: int) -> None:
        if limit and page == limit:
            log.error("fault injection: killing the process", extra={"fields": {"page": page}})
            sys.stdout.flush()
            os._exit(137)
    return hook


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logical-date", type=timestamp, required=True)
    parser.add_argument("--window-minutes", type=int, default=60)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--force", action="store_true", help="extract again and replace the published attempt")
    parser.add_argument("--kill-after-page", type=int, default=0)
    args = parser.parse_args(argv)
    logs.configure("orders-extractor", run_id=args.run_id)
    try:
        window = Window.for_logical_date(args.logical_date, timedelta(minutes=args.window_minutes))
        wait_until_settled(window, float(os.getenv("SETTLE_SECONDS", "90")))
        timeout = httpx.Timeout(float(os.getenv("READ_TIMEOUT_SECONDS", "60")), connect=10)
        with httpx.Client(base_url=os.environ["ORDERS_API_URL"], timeout=timeout) as http:
            client = OrdersClient(http, os.environ["ORDERS_API_TOKEN"], Pacer(float(os.getenv("MAX_RPS", "1"))),
                                  RetryPolicy(max_attempts=int(os.getenv("MAX_ATTEMPTS", "10"))), args.run_id)
            Extractor(open_store(os.environ["RAW_STORE"]), client, int(os.getenv("PAGE_SIZE", "500")),
                      after_page=kill_after(args.kill_after_page)).run(window, args.run_id, args.force)
        return 0
    except Exception:
        log.exception("extraction failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
