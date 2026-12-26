import itertools
from datetime import date

import pytest
from fastapi.testclient import TestClient

from services.orders_api.app import create_app
from services.orders_api.chaos import Chaos, ChaosConfig, RateLimiter
from services.simdata.orders import DAY, OrderBook, SimConfig, epoch, iso

SIM = SimConfig(start=date(2026, 11, 1), orders_per_day=300)
NOW = epoch(date(2026, 12, 10))
AUTH = {"Authorization": "Bearer t"}
ADMIN = {"Authorization": "Bearer adm"}


class Clock:
    now = NOW

    def __call__(self):
        return self.now


def make(chaos=None, limit=10_000):
    clock = Clock()
    app = create_app(SIM, chaos or ChaosConfig(enabled=False), ["t"], "adm", clock=clock,
                     limiter=RateLimiter(limit, clock=lambda: 0.0))
    return TestClient(app), clock


def params(after=NOW - 2 * DAY, before=NOW, **kw):
    return {"updated_after": iso(after), "updated_before": iso(before), "page_size": 50, **kw}


def pages(client, **kw):
    out, token = [], None
    while True:
        r = client.get("/v1/orders", headers=AUTH, params=params(**kw, **({"page_token": token} if token else {})))
        assert r.status_code == 200, r.text
        out.append(r.json()["data"])
        token = r.json()["next_page_token"]
        if not token:
            return out


def test_pagination_is_complete_and_ordered():
    client, _ = make()
    rows = [r for p in pages(client) for r in p]
    snap = OrderBook(SIM).snapshot(NOW)
    lo, hi = snap.window(NOW - 2 * DAY, NOW)
    assert rows == [snap.record(i) for i in range(lo, hi)] and len(rows) > 300
    assert len({r["order_id"] for r in rows}) == len(rows)


def test_duplicate_chaos_repeats_last_record_of_previous_page():
    client, _ = make(ChaosConfig(rate_429=0, rate_5xx=0, rate_slow=0, rate_duplicate=1))
    got = pages(client)
    assert all(b[0] == a[-1] for a, b in itertools.pairwise(got))


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer nope"}])
def test_bad_tokens_get_401(headers):
    client, _ = make()
    assert client.get("/v1/orders", headers=headers, params=params()).status_code == 401


def test_hard_rate_limit_sends_retry_after():
    client, _ = make(limit=5)
    codes = [client.get("/v1/orders", headers=AUTH, params=params()) for _ in range(6)]
    assert [r.status_code for r in codes] == [200] * 5 + [429]
    assert codes[-1].headers["retry-after"] == "1"


def test_chaos_rates_and_reproducibility():
    a, b = Chaos(ChaosConfig()), Chaos(ChaosConfig())
    outcomes = [a.outcome() for _ in range(20_000)]
    assert outcomes == [b.outcome() for _ in range(20_000)]
    assert outcomes.count("429") / 20_000 == pytest.approx(0.10, abs=0.01)
    assert (outcomes.count("500") + outcomes.count("503")) / 20_000 == pytest.approx(0.03, abs=0.005)


@pytest.mark.parametrize("config,codes", [
    ({"rate_429": 1, "rate_5xx": 0}, {429}), ({"rate_429": 0, "rate_5xx": 1}, {500, 503})])
def test_chaos_can_be_changed_at_runtime(config, codes):
    client, _ = make()
    assert client.put("/admin/chaos", headers=ADMIN, json=config).status_code == 200
    r = client.get("/v1/orders", headers=AUTH, params=params())
    assert r.status_code in codes
    assert r.status_code != 429 or r.headers["retry-after"] == "2"


def test_forced_refund_appears_as_an_update():
    client, clock = make()
    r = client.post("/admin/orders/ORD-5700/status", headers=ADMIN, json={"order_status": "refunded"})
    assert r.status_code == 200
    clock.now += 60
    rows = [x for p in pages(client, after=NOW, before=NOW + 60) for x in p]
    match = [x for x in rows if x["order_id"] == "ORD-5700"]
    assert match and match[0]["order_status"] == "refunded"


def test_full_size_dataset_meets_the_brief():
    cfg = SimConfig()
    now = epoch(cfg.start) + 60 * DAY - 1
    snap = OrderBook(cfg).snapshot(now)
    n = len(snap)
    assert n >= 1_000_000
    assert (snap.cols["customer"][:n] == 0).mean() == pytest.approx(0.05, abs=0.002)
    assert set(snap.status) == {0, 1, 2, 3}
    age = snap.updated - snap.cols["created"][:n]
    assert age.min() >= 0 and 25 * DAY < age.max() <= 30 * DAY
