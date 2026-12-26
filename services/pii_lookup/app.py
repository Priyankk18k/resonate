"""pii-lookup: contact details of one customer, for the support team, with an audit record per lookup.

Access control is Cloud Run IAM: only the support group has the invoker role, and Cloud Run rejects everyone else
before this code runs. Cloud Run has then verified the caller's token, so its email can be trusted here. The service
must never be deployed with unauthenticated access.
"""

import base64
import json
import logging
import re
import uuid
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field

from services.common import logs
from services.common.bq import Query, connect

log = logging.getLogger("pii-lookup")
LOOKUP = "SELECT customer_id, name, email, phone, address FROM pii_vault.customers WHERE customer_id = @customer_id"
AUDIT = """
INSERT INTO pii_vault.access_log (lookup_id, looked_up_at, actor, customer_id, outcome)
VALUES (@lookup_id, @looked_up_at, @actor, @customer_id, @outcome)
"""


class LookupRequest(BaseModel):
    # In the body, not the URL, because URLs are kept in request logs.
    customer_id: str = Field(max_length=64, examples=["CUST-10"])


class Contact(BaseModel):
    lookup_id: str
    customer_id: str
    name: str
    email: str
    phone: str
    address: str


def caller(authorization: Annotated[str | None, Header()] = None) -> str:
    """Email from the identity token that Cloud Run has already verified."""
    try:
        payload = (authorization or "").removeprefix("Bearer ").split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        email, verified = claims["email"], claims["email_verified"]
    except (IndexError, ValueError, KeyError, TypeError) as exc:
        raise HTTPException(401, "an identity token with an email is required") from exc
    if verified is not True or not isinstance(email, str):
        raise HTTPException(401, "the email address is not verified")
    if email.endswith(".gserviceaccount.com"):  # second barrier, in case IAM is ever misconfigured
        raise HTTPException(403, "only people may look up customers")
    return email


def create_app(query: Query) -> FastAPI:
    app = FastAPI(title="Customer contact lookup", version="1.0.0")

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.post("/v1/lookups")
    def lookup(body: LookupRequest, actor: Annotated[str, Depends(caller)], response: Response) -> Contact:
        """Returns contact details. If the audit record cannot be written, nothing is returned."""
        lookup_id, rows, outcome = str(uuid.uuid4()), [], "invalid_id"
        if re.fullmatch(r"CUST-\d+", body.customer_id):
            try:
                rows = query(LOOKUP, {"customer_id": ("STRING", body.customer_id)})
                outcome = "found" if rows else "not_found"
            except Exception as exc:  # noqa: BLE001 - every failure must still be audited
                log.error("vault query failed", extra={"fields": {"lookup_id": lookup_id, "error": type(exc).__name__}})
                outcome = "error"
        try:
            query(AUDIT, {"lookup_id": ("STRING", lookup_id), "looked_up_at": ("TIMESTAMP", datetime.now(UTC)),
                          "actor": ("STRING", actor), "customer_id": ("STRING", body.customer_id),
                          "outcome": ("STRING", outcome)})
        except Exception as exc:  # noqa: BLE001 - any failure must refuse the lookup
            log.error("audit write failed", extra={"fields": {"lookup_id": lookup_id, "error": type(exc).__name__}})
            raise HTTPException(503, "the lookup could not be audited, so it was refused") from None
        log.info("lookup", extra={"fields": {"lookup_id": lookup_id, "actor": actor, "outcome": outcome}})
        if outcome != "found":
            status = {"invalid_id": 400, "not_found": 404, "error": 503}[outcome]
            raise HTTPException(status, {"outcome": outcome, "lookup_id": lookup_id})
        response.headers["Cache-Control"] = "no-store"
        return Contact(lookup_id=lookup_id, **rows[0])

    return app


def from_env() -> FastAPI:
    logs.configure("pii-lookup")
    return create_app(connect())
