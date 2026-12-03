import asyncio
import time

import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.errors import BadGateway, BadRequest, DeadlineExceeded, GatewayError, ServiceUnavailable
from gateway.providers.fake import FakeProvider
from gateway.retry import AttemptLog
from gateway.router import Router
from gateway.schemas import ChatRequest
from tests.test_auth_limits import KEYS, auth, body

REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20)


class FakeClock:
    def __init__(self):
        self.t = 1000.0
    def __call__(self) -> float:
        return self.t


def make_router(a, b, breaker_clock=None):
    # Scaled-down timings so tests run in real time: deadline 0.6 s, attempt 0.25 s, jitter 0.
    return Router({"fast": [a, b]}, deadline_s=0.6, attempt_timeout_s=0.25, min_attempt_s=0.1,
                  breaker_clock=breaker_clock or time.monotonic, rand=lambda: 0.0)


def run(router):
    log = AttemptLog()
    reply, served = asyncio.run(router.complete(REQ, log))
    return served, log


def test_down_retried_once_then_failover():
    a, b = FakeProvider("A", mode="down"), FakeProvider("B")
    served, log = run(make_router(a, b))
    assert served == "B"
    assert (a.calls, b.calls, log.retries) == (["down", "down"], ["ok"], 1)


def test_timeout_fails_over_without_retry():
    a, b = FakeProvider("A", mode="slow", delay=2.0), FakeProvider("B")
    t0 = time.monotonic()
    served, log = run(make_router(a, b))
    took = time.monotonic() - t0
    assert served == "B" and a.calls == ["slow"]
    assert log.errors == ["A:ProviderTimeout"]
    assert 0.24 < took < 0.4                         # one attempt budget, then B at once


def test_bad_request_never_fails_over():
    a, b = FakeProvider("A", mode="bad_request"), FakeProvider("B")
    with pytest.raises(BadRequest):
        run(make_router(a, b))
    assert b.calls == []


def test_both_hang_is_504():
    a, b = FakeProvider("A", mode="slow", delay=2.0), FakeProvider("B", mode="slow", delay=2.0)
    with pytest.raises(DeadlineExceeded):
        run(make_router(a, b))


def test_invalid_then_down_is_502():
    a, b = FakeProvider("A", mode="invalid"), FakeProvider("B", mode="down")
    with pytest.raises(BadGateway):
        run(make_router(a, b))


def test_config_errors_everywhere_is_500():
    a, b = FakeProvider("A", mode="config_error"), FakeProvider("B", mode="config_error")
    with pytest.raises(GatewayError) as ei:
        run(make_router(a, b))
    assert ei.value.status == 500


def test_breaker_opens_then_skips_then_probes():
    clock = FakeClock()
    a, b = FakeProvider("A", mode="down"), FakeProvider("B")
    r = make_router(a, b, breaker_clock=clock)
    for _ in range(5):                               # 5 requests x 2 calls = 10 failures on A
        run(r)
    assert r.breakers["A"].state == "open" and len(a.calls) == 10
    served, log = run(r)                             # 6th request: A not called at all
    assert served == "B" and len(a.calls) == 10 and log.errors == ["A:CircuitOpen"]
    clock.t += 30                                    # cooldown over
    a.mode = "ok"
    served, _ = run(r)                               # this request is the probe
    assert served == "A" and r.breakers["A"].state == "closed"
    assert r.breakers["A"].transitions == ["closed->open", "open->half_open", "half_open->closed"]


def test_every_call_counts_not_every_request():
    clock = FakeClock()
    a, b = FakeProvider("A", script=["down", "ok"] * 6), FakeProvider("B")
    r = make_router(a, b, breaker_clock=clock)
    for _ in range(5):
        served, _ = run(r)
        assert served == "A"                         # every request succeeded after its retry
    assert r.breakers["A"].state == "closed"         # 10 calls, 50% failed, but the check runs on failures
    served, log = run(r)                             # call 11 fails: last 10 = 5 F / 10 -> opens
    assert r.breakers["A"].state == "open"
    assert served == "B" and log.errors == ["A:ProviderError", "A:CircuitOpen"]   # retry blocked


def test_all_open_is_503_with_smallest_cooldown():
    clock = FakeClock()
    a, b = FakeProvider("A"), FakeProvider("B")
    r = make_router(a, b, breaker_clock=clock)
    r.breakers["A"]._open()                          # opened at t = 1000
    clock.t += 10
    r.breakers["B"]._open()                          # opened at t = 1010
    clock.t += 2                                     # now 1012: A has 18 s left, B 28 s
    with pytest.raises(ServiceUnavailable) as ei:
        run(r)
    assert ei.value.headers["Retry-After"] == "18"
    assert a.calls == [] and b.calls == []


def test_app_maps_503_and_refunds_tpm():
    routes = {"fast": [FakeProvider("A", mode="down"), FakeProvider("B", mode="down")]}
    with TestClient(create_app(KEYS, routes=routes)) as client:
        r = client.post("/v1/chat/completions", json=body(max_tokens=1000), headers=auth("gw_test_lab_app"))
        assert r.status_code == 503 and r.headers["retry-after"] == "1"
        lim = client.app.state.limiters["lab"]
        assert lim.tpm.tokens > 2990                 # 1,006 reserved, all refunded
