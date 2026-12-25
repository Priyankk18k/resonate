import json
import random
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from services.orders_api.app import create_app
from services.orders_api.chaos import ChaosConfig, RateLimiter
from services.orders_extractor.client import ApiError, OrdersClient, Pacer, RetryPolicy, retry_after_seconds
from services.orders_extractor.extract import ConcurrentRun, ExtractionError, Extractor, Window
from services.orders_extractor.main import wait_until_settled
from services.orders_extractor.storage import LocalStore
from services.simdata.orders import DAY, SimConfig, epoch

NOW = epoch(date(2026, 12, 10))
WINDOW = Window(datetime(2026, 12, 8, tzinfo=UTC), datetime(2026, 12, 10, tzinfo=UTC))


class Killed(BaseException):
    pass


class Time:
    def __init__(self):
        self.now, self.slept = 0.0, []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def api(chaos=None, now=NOW, limiter=None):
    app = create_app(SimConfig(start=date(2026, 11, 1), orders_per_day=300), chaos or ChaosConfig(enabled=False),
                     ["t"], "adm", clock=lambda: now, limiter=limiter or RateLimiter(10**9))
    return TestClient(app)


def client(http, t=None, rate=1000.0, **policy):
    t = t or Time()
    return OrdersClient(http, "t", Pacer(rate, t.clock, t.sleep), RetryPolicy(**policy), "run", t.sleep,
                        random.Random(1))


def mock(responses):
    calls, queue = [], iter(responses)

    def handler(request):
        calls.append(request)
        item = next(queue)
        if isinstance(item, Exception):
            raise item
        return item

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://api"), calls


def page(rows=1, token=None):
    return httpx.Response(200, json={"data": [{}] * rows, "next_page_token": token})


def files(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_kill_after_page_50_then_rerun_is_identical_to_a_clean_run(tmp_path):
    Extractor(LocalStore(tmp_path / "clean"), client(api()), page_size=10).run(WINDOW, "run")
    clean = files(tmp_path / "clean")
    assert sum("page-" in n for n in clean) >= 75

    def kill(number):
        if number == 50:
            raise Killed

    store = LocalStore(tmp_path / "killed")
    with pytest.raises(Killed):
        Extractor(store, client(api()), page_size=10, after_page=kill).run(WINDOW, "run")
    partial = files(tmp_path / "killed")
    assert len(partial) == 50 and not any("_SUCCESS" in n or "_manifest" in n for n in partial)

    # The source has moved on by a day before the rerun.
    Extractor(store, client(api(now=NOW + DAY)), page_size=10).run(WINDOW, "run")
    assert files(tmp_path / "killed") == clean
    ids = [r["order_id"] for n, b in clean.items() if "page-" in n for r in json.loads(b)["data"]]
    assert len(ids) == len(set(ids))


def test_survives_heavy_chaos_with_the_same_data(tmp_path):
    chaos = ChaosConfig(rate_429=0.3, rate_5xx=0.1, rate_slow=0, rate_duplicate=0)
    c = client(api(chaos))
    Extractor(LocalStore(tmp_path / "a"), c, page_size=20).run(WINDOW, "run")
    Extractor(LocalStore(tmp_path / "b"), client(api()), page_size=20).run(WINDOW, "run")
    assert files(tmp_path / "a") == files(tmp_path / "b")
    assert c.stats["http_429"] and c.stats["http_5xx"]


def test_published_window_is_not_extracted_again(tmp_path):
    http, calls = mock([page(3)])
    e = Extractor(LocalStore(tmp_path), client(http))
    assert e.run(WINDOW, "run") == e.run(WINDOW, "other")
    assert len(calls) == 1


def test_force_publishes_a_new_attempt_and_keeps_the_old_one_until_done(tmp_path):
    store = LocalStore(tmp_path)
    http, _ = mock([page(3), page(4, "x"), httpx.Response(401), page(5)])
    e = Extractor(store, client(http))
    marker = f"{WINDOW.prefix}/_SUCCESS"
    e.run(WINDOW, "run")
    with pytest.raises(ApiError):
        e.run(WINDOW, "run", force=True)
    assert json.loads(store.read(marker))["attempt"] == 1
    assert e.run(WINDOW, "run", force=True)["rows"] == 9
    assert json.loads(store.read(marker)) == {"attempt": 2, "pages": 2, "rows": 9}


def test_rejected_saved_token_starts_a_clean_attempt(tmp_path):
    http, _ = mock([page(1, "a"), httpx.Response(401), httpx.Response(400), page(7)])
    e = Extractor(LocalStore(tmp_path), client(http))
    with pytest.raises(ApiError):
        e.run(WINDOW, "run")
    manifest = e.run(WINDOW, "run")
    assert (manifest["attempt"], manifest["rows"]) == (2, 7)


def test_concurrent_run_loses_cleanly(tmp_path):
    store = LocalStore(tmp_path)
    store_path = f"{WINDOW.prefix}/attempt=1/page-00001.json"

    def handler(_):
        if store.read(store_path) is None:
            store.create(store_path, b'{"data": [], "next_page_token": "other"}')
        return page(2)

    http = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://api")
    with pytest.raises(ConcurrentRun):
        Extractor(store, client(http)).run(WINDOW, "run")
    assert store.read(f"{WINDOW.prefix}/_SUCCESS") is None


@pytest.mark.parametrize("bad", [b"<html>", b"[]", b'{"data": []}', b'{"data": 1, "next_page_token": null}'])
def test_malformed_response_is_not_saved(tmp_path, bad):
    http, _ = mock([httpx.Response(200, content=bad)])
    with pytest.raises(ExtractionError):
        Extractor(LocalStore(tmp_path), client(http)).run(WINDOW, "run")
    assert not files(tmp_path)


def test_repeated_token_does_not_loop_forever(tmp_path):
    http, _ = mock([page(1, "a"), page(1, "a")])
    with pytest.raises(ExtractionError, match="twice"):
        Extractor(LocalStore(tmp_path), client(http)).run(WINDOW, "run")


def test_retry_after_is_a_minimum_and_backoff_grows():
    t = Time()
    http, _ = mock([httpx.Response(429, headers={"Retry-After": "7"}), httpx.Response(503),
                    httpx.ReadTimeout("slow"), page()])
    client(http, t, base_seconds=4).get_page({})
    first, second, third = [s for s in t.slept if s > 0.01]
    assert 7 <= first <= 11 and second <= 8 and third <= 16


def test_retries_are_bounded():
    http, calls = mock([httpx.Response(503)] * 20)
    with pytest.raises(ApiError, match="gave up after 4"):
        client(http, max_attempts=4).get_page({})
    assert len(calls) == 4


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422, 501])
def test_unsafe_errors_are_not_retried(status):
    http, calls = mock([httpx.Response(status)] * 2)
    with pytest.raises(ApiError):
        client(http).get_page({})
    assert len(calls) == 1


def test_excessive_retry_after_fails_instead_of_hanging():
    http, _ = mock([httpx.Response(429, headers={"Retry-After": "9999"})])
    with pytest.raises(ApiError, match="exceeds"):
        client(http).get_page({})


def test_retry_after_formats():
    now = datetime(2026, 12, 1, tzinfo=UTC)
    assert retry_after_seconds("Tue, 01 Dec 2026 00:00:30 GMT", now) == 30
    assert [retry_after_seconds(v) for v in (None, "3", "-1", "soon")] == [0, 3, 0, 0]


def test_four_parallel_jobs_at_one_rps_stay_under_the_api_limit():
    """Each job gets MAX_RPS=1 and the Airflow pool has 4 slots, so the API never sees more than 5 rps."""
    sent = []
    for job in range(4):
        t = Time()
        t.now = job * 0.13
        pacer = Pacer(1, t.clock, t.sleep)
        for _ in range(50):
            pacer.wait()
            sent.append(t.now)
    assert max(sum(s <= x < s + 1 for x in sent) for s in sent) <= 5


def test_window_comes_from_the_logical_date():
    w = Window.for_logical_date(datetime.fromisoformat("2026-12-01T05:30:00+05:30"))
    assert w.prefix == "raw/orders/dt=2026-12-01/window=20261201T000000Z_20261201T010000Z"
    following = Window.for_logical_date(w.end)
    assert following.start == w.end and following.end - following.start == timedelta(hours=1)
    with pytest.raises(ValueError):
        Window.for_logical_date(datetime(2026, 12, 1))


def test_waits_for_the_source_to_settle():
    t = Time()
    end = WINDOW.end.timestamp()
    wait_until_settled(WINDOW, 90, lambda: end + 30, t.sleep)
    assert t.slept == [60]
    with pytest.raises(ValueError):
        wait_until_settled(WINDOW, 90, lambda: end - 3600, t.sleep)
