"""Honours a deletion request: one customer is removed or made unlinkable in every layer.

The customer's orders stay, because finance needs the totals, but they move to a random customer ID that leads to
nobody. Contact details are overwritten or deleted. The same replacement is used everywhere, so a replay from raw
still gives the same numbers.

The request is a file, vault/erasure-requests/<request_id>, that holds the customer ID. This keeps the ID out of
job arguments and logs. A second run with --verify must find nothing. Only then is the request file, and with it
the link between the old and the new ID, deleted. Each run adds its evidence to audit.erasures.
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import re
import secrets
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import pyarrow.compute as pc
import pyarrow.parquet as pq

from services.common import bq, contracts, logs
from services.common.storage import Store, open_store
from services.common.tokens import customer_token
from warehouse.tables import CATALOG

log = logging.getLogger("customer-erasure")
STORES = ("landing", "raw", "processed", "vault", "quarantine")
FILES = (("landing", "landing/customers/"), ("raw", "raw/customers/"), ("raw", "raw/orders/"), ("processed", "clean/"),
         ("processed", "enriched/"), ("vault", "customers/"), ("quarantine", ""))
EVIDENCE = """
INSERT INTO audit.erasures (request_id, customer_token, step, layer, found, checked_at)
VALUES (@request_id, @customer_token, @step, @layer, @found, @checked_at)
"""


def scrub_csv(body: bytes, old: str, new: str) -> tuple[bytes, int]:
    """Blanks the customer's line and leaves every other line as it was."""
    rules, lines, found = contracts.load("customers")["columns"], body.split(b"\n"), 0
    header = next(csv.reader([lines[0].decode()]))
    for i, line in enumerate(lines):
        if line.startswith(f"{old},".encode()):
            row = dict(zip(header, next(csv.reader([line.decode()])), strict=False))
            for column in row:
                if column not in rules or rules[column]["classification"] == "pii":
                    row[column] = "erased@erased" if column == "email" else "erased"
            row |= {"customer_id": new, "marketing_consent": "N"}
            out = io.StringIO()
            csv.writer(out, lineterminator="").writerow(row.values())
            lines[i], found = out.getvalue().encode(), found + 1
    return b"\n".join(lines), found


def scrub_json(body: bytes, old: str, new: str) -> tuple[bytes, int]:
    return re.subn(rb'("customer_id":\s*)"%s"' % old.encode(), rb'\1"%s"' % new.encode(), body)


def scrub_parquet(body: bytes, old: str, new: str, drop: bool) -> tuple[bytes, int]:
    source = pq.ParquetFile(io.BytesIO(body))
    if "customer_token" not in source.schema_arrow.names:
        return body, 0
    hit = pc.fill_null(pc.equal(source.read(["customer_token"])[0], old), False)
    if not (found := pc.sum(hit).as_py()):
        return body, 0
    table = source.read()
    if drop:
        table = table.filter(pc.invert(hit))
    else:
        for column, value in (("customer_token", new), ("marketing_consent", "N"), ("extra_attributes", "{}")):
            if column in table.column_names:
                i = table.column_names.index(column)
                table = table.set_column(i, table.schema.field(i), pc.if_else(hit, value, table[column]))
    out = io.BytesIO()
    pq.write_table(table, out, use_deprecated_int96_timestamps=True)  # the timestamp format Spark writes
    return out.getvalue(), found


class Erasure:
    def __init__(self, stores: dict[str, Store], query: bq.Query, key: bytes, request_id: str):
        self.stores, self.query, self.request_id = stores, query, request_id
        self.request = f"erasure-requests/{request_id}"
        body = (stores["vault"].read(self.request) or b"").decode().strip()
        if re.fullmatch(r"CUST-\d+", body):
            body = json.dumps({"old": body, "new": f"CUST-9{secrets.randbelow(10**17):017d}"})
            stores["vault"].replace(self.request, body.encode())  # saved first, so a retry uses the same ID
        if not body.startswith("{"):
            raise ValueError(f"{self.request} must hold a customer ID such as CUST-10")
        ids = json.loads(body)
        self.old, self.new = ids["old"], ids["new"]
        self.old_token, self.new_token = customer_token(key, self.old), customer_token(key, self.new)

    def run(self, verify: bool = False) -> dict[str, int]:
        # From now on the Spark job drops this customer, in case the source sends them again.
        self.stores["processed"].replace(f"erased/{self.old_token}", b"")
        found = {f"{name}/{prefix}".rstrip("/"): self.files(self.stores[name], prefix, name) for name, prefix in FILES}
        found |= {name: self.table(name, spec["columns"]) for name, spec in CATALOG["tables"].items()
                  if "customer_token" in spec["columns"] and not name.startswith("audit.")}
        step = "verify" if verify else "erase"
        for layer, n in found.items():
            self.query(EVIDENCE, {
                "request_id": ("STRING", self.request_id), "customer_token": ("STRING", self.old_token),
                "step": ("STRING", step), "layer": ("STRING", layer), "found": ("INT64", n),
                "checked_at": ("TIMESTAMP", datetime.now(UTC))})
        log.info("pass finished", extra={"fields": {"step": step, "found": found}})
        if verify:
            if any(found.values()):
                raise RuntimeError("the customer was still found, and has been removed again. Run the check once more")
            self.stores["vault"].delete(self.request)
        return found

    def files(self, store: Store, prefix: str, layer: str) -> int:
        with ThreadPoolExecutor(8) as pool:
            return sum(pool.map(lambda path: self.file(store, path, layer), store.list(prefix)))

    def file(self, store: Store, path: str, layer: str) -> int:
        if path.endswith(".parquet"):
            old, new, scrub = self.old_token, self.new_token, lambda *a: scrub_parquet(*a, drop=layer == "vault")
        elif path.endswith(".csv") or "/page-" in path:
            old, new, scrub = self.old, self.new, scrub_csv if path.endswith(".csv") else scrub_json
        else:
            return 0
        if (body := store.read(path)) is None:
            return 0  # expired since it was listed
        clean, found = scrub(body, old, new)
        if found:
            store.replace(path, clean)
        if path.endswith(".csv"):
            self.fix_marker(store, path, clean)
        return found

    def fix_marker(self, store: Store, path: str, body: bytes) -> None:
        """The marker holds a checksum of the file, and the Spark state remembers it to spot changed files."""
        folder = path.rsplit("/", 1)[0]
        if not (marker := json.loads(store.read(f"{folder}/_SUCCESS") or b"{}")):
            return
        checksum = hashlib.sha256(body).hexdigest()
        if marker["sha256"] != checksum:
            store.replace(f"{folder}/_SUCCESS", json.dumps(marker | {"sha256": checksum, "bytes": len(body)}).encode())
        dt, delivery = re.search(r"dt=([\d-]+)/delivery=(\w+)", folder).groups()
        state = f"state/customers/{dt}_{delivery}.json"
        entry = json.loads(self.stores["processed"].read(state) or b"{}")
        if entry and entry["version"] != checksum:
            self.stores["processed"].replace(state, json.dumps(entry | {"version": checksum}).encode())

    def table(self, name: str, columns: list[str]) -> int:
        old = {"old": ("STRING", self.old_token)}
        if found := self.query(f"SELECT COUNT(*) AS n FROM {name} WHERE customer_token = @old", old)[0]["n"]:
            if name.startswith("pii_vault."):
                self.query(f"DELETE FROM {name} WHERE customer_token = @old", old)
            else:
                values = {"customer_token": "@new", "marketing_consent": "'N'", "extra_attributes": "NULL"}
                changes = ", ".join(f"{c} = {v}" for c, v in values.items() if c in columns)
                self.query(f"UPDATE {name} SET {changes} WHERE customer_token = @old",
                           old | {"new": ("STRING", self.new_token)})
        return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--request-id", required=True)
    parser.add_argument("--verify", action="store_true", help="fail if the customer is still found anywhere")
    args = parser.parse_args(argv)
    logs.configure("customer-erasure", run_id=args.request_id)
    try:
        stores = {name: open_store(os.environ[f"{name.upper()}_STORE"]) for name in STORES}
        Erasure(stores, bq.connect(), os.environ["TOKEN_KEY"].encode(), args.request_id).run(args.verify)
        return 0
    except Exception:
        log.exception("erasure failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
