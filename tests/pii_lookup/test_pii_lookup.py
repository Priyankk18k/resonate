import base64
import json

import pytest
from fastapi.testclient import TestClient

from services.pii_lookup import app as module
from services.pii_lookup.app import AUDIT, LOOKUP, create_app
from tests.local_bigquery import LocalBigQuery

PERSON = {"customer_id": "CUST-10", "name": "Alex Doe", "email": "alex@example.com", "phone": "+1-555-0100",
          "address": "1 Main St"}


def token(email="sam@example.com", verified=True):
    claims = base64.urlsafe_b64encode(json.dumps({"email": email, "email_verified": verified}).encode()).decode()
    return {"Authorization": f"Bearer header.{claims.rstrip('=')}.signature"}


@pytest.fixture
def bq():
    db = LocalBigQuery()
    db.insert("pii_vault.customers", PERSON, {**PERSON, "customer_id": "CUST-11"})
    return db


def look(query, customer="CUST-10", headers=None):
    return TestClient(create_app(query)).post(
        "/v1/lookups", json={"customer_id": customer}, headers=token() if headers is None else headers)


def audit(bq):
    return [(r["actor"], r["customer_id"], r["outcome"]) for r in bq.query("SELECT * FROM pii_vault.access_log")]


def test_lookup_returns_one_customer_and_is_audited(bq):
    response = look(bq.api)
    body = response.json()
    record = bq.query("SELECT * FROM pii_vault.access_log")[0]
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    assert {k: body[k] for k in PERSON} == PERSON
    assert body["lookup_id"] == record["lookup_id"] and record["looked_up_at"]
    assert audit(bq) == [("sam@example.com", "CUST-10", "found")]


@pytest.mark.parametrize("customer,code,outcome", [
    ("CUST-99", 404, "not_found"), ("' OR 1=1 --", 400, "invalid_id"), ("CUST-1%", 400, "invalid_id")])
def test_unsuccessful_lookups_are_audited_too(bq, customer, code, outcome):
    bq_api = bq.api if "'" not in customer else lambda sql, p: bq.api(sql, {**p, "customer_id": ("STRING", "quoted")})
    assert look(bq_api, customer).status_code == code
    assert [a[2] for a in audit(bq)] == [outcome]


def test_no_audit_means_no_data(bq):
    def broken(sql, params):
        if sql == AUDIT:
            raise RuntimeError("down")
        return bq.api(sql, params)

    response = look(broken)
    assert response.status_code == 503 and "Alex" not in response.text


def test_vault_failure_is_audited(bq):
    def broken(sql, params):
        if sql == LOOKUP:
            raise RuntimeError("down")
        return bq.api(sql, params)

    assert look(broken).status_code == 503
    assert [a[2] for a in audit(bq)] == ["error"]


@pytest.mark.parametrize("headers,code", [
    ({}, 401), ({"Authorization": "Bearer junk"}, 401), ({"Authorization": "Bearer a.!!.c"}, 401),
    (token(verified=False), 401), (token("pipeline@p.iam.gserviceaccount.com"), 403)])
def test_callers_without_a_verified_personal_identity_are_refused(bq, headers, code):
    response = look(bq.api, headers=headers)
    assert response.status_code == code and not audit(bq)


def test_logs_hold_no_customer_details(bq, monkeypatch):
    seen = []
    monkeypatch.setattr(module.log, "info", lambda message, extra: seen.append(str((message, extra))))
    look(bq.api)
    assert seen and not any(str(v) in seen[0] for v in PERSON.values())
