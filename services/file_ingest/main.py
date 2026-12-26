"""Moves delivered files from landing to raw, after checking that they are complete and follow the contract.

A bad file never reaches raw. It is reported once, by the run that found it, and does not hold up other files.
"""

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import sys

from services.common import contracts, logs
from services.common.storage import AlreadyExists, Store, open_store

log = logging.getLogger("file-ingest")
MARKER = re.compile(r"landing/(\w+)/dt=[\d-]+/delivery=\w+/_SUCCESS$")


def check(source: str, body: bytes, marker: dict) -> None:
    if hashlib.sha256(body).hexdigest() != marker["sha256"]:
        raise ValueError(f"source '{source}': checksum does not match its marker")
    if source == "fx_rates":
        columns = list(json.loads(body))
    else:
        columns = next(csv.reader([body.split(b"\n", 1)[0].decode()]))
        if body.count(b"\n") - 1 != marker["row_count"]:
            raise ValueError(f"source '{source}': row count does not match its marker")
    if added := contracts.check_columns(contracts.load(source), columns):
        log.warning("new columns", extra={"fields": {"source": source, "columns": added}})


def ingest(landing: Store, raw: Store, run_id: str) -> tuple[int, list[str]]:
    """Returns the number of accepted files and the problems found by this run (also when it is retried)."""
    accepted, problems = 0, []
    done = set(raw.list("raw/")) | set(raw.list("rejected/"))
    for path in landing.list("landing/"):
        if not (m := MARKER.match(path)):
            continue
        folder = path.removeprefix("landing/").removesuffix("/_SUCCESS")
        rejected = f"rejected/{folder}.json"
        if rejected in done:
            earlier = json.loads(raw.read(rejected))
            problems += [earlier["error"]] if earlier["run_id"] == run_id else []
            continue
        if f"raw/{folder}/_SUCCESS" in done:
            continue
        marker = json.loads(landing.read(path))
        body = landing.read(f"landing/{folder}/{marker['file']}")
        try:
            check(m[1], body, marker)
        except (ValueError, contracts.BreakingSchemaChange) as exc:
            log.error("file rejected", extra={"fields": {"path": path, "source": m[1], "error": str(exc)}})
            raw.replace(rejected, json.dumps({"run_id": run_id, "error": str(exc)}).encode())
            problems.append(str(exc))
            continue
        raw.replace(f"raw/{folder}/{marker['file']}", body)
        try:
            raw.create(f"raw/{folder}/_SUCCESS", json.dumps(marker).encode())
        except AlreadyExists:
            continue  # another run accepted the same file at the same time
        accepted += 1
        log.info("accepted", extra={"fields": {"path": path, "rows": marker["row_count"]}})
    return accepted, problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    logs.configure("file-ingest", run_id=args.run_id)
    try:
        _, problems = ingest(open_store(os.environ["LANDING_STORE"]), open_store(os.environ["RAW_STORE"]), args.run_id)
        return 1 if problems else 0
    except Exception:
        log.exception("ingest failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
