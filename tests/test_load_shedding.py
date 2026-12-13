import asyncio

import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.errors import DeadlineExceeded, ServiceUnavailable
from gateway.providers.base import ProviderError, ProviderRateLimited
from gateway.providers.fake import FakeProvider, SimulatedProvider
from gateway.providers.faults import FaultInjector, Faults
from gateway.retry import AttemptLog
from gateway.router import Router
from gateway.schemas import ChatRequest
from tests.test_auth_limits import KEYS, auth
from tests.test_streaming import read_sse, stream_body

REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20)


def sim_router(p, limit=None, backup=None):
    # Scaled down 10x: service 0.1 s, attempt budget 0.25 s, deadline 0.6 s.
    route = [p] + ([backup] if backup else [])
    return Router({"fast": route}, deadline_s=0.6, attempt_timeout_s=0.25, min_attempt_s=0.1,
                  rand=lambda: 0.0, max_in_flight={p.name: limit} if limit else None)


async def burst(r, n):
    async def one():
        log = AttemptLog()
        try:
            _, served = await r.complete(REQ, log)
            return served
        except (DeadlineExceeded, ServiceUnavailable) as e:
            return type(e).__name__
    return await asyncio.gather(*(one() for _ in range(n)))


def test_simulated_provider_keeps_working_after_caller_left():
    p = SimulatedProvider("sim", slots=1, service_s=(0.2, 0.2))

    async def go():
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(p.complete(REQ), 0.05)   # we give up after 0.05 s
        await asyncio.sleep(0.3)                             # the provider does not
    asyncio.run(go())
    assert (p.started, p.finished, p.wasted) == (1, 1, 1)


def test_without_limit_overload_becomes_timeouts_and_wasted_work():
    # 2 slots x 0.1 s. 10 at once: finish at 0.1, 0.1, 0.2, 0.2, 0.3 ... the 5th onwards
    # would finish after the 0.25 s attempt budget, so they time out, and the provider
    # still serves them (wasted work).
    p = SimulatedProvider("sim", slots=2, service_s=(0.1, 0.1))
    async def go():
        out = await burst(sim_router(p), 10)
        await asyncio.sleep(0.5)                     # same event loop: abandoned work finishes
        return out
    out = asyncio.run(go())
    assert out.count("sim") == 4 and out.count("DeadlineExceeded") == 6
    assert p.wasted == 6                             # all 6 timed-out calls were still served


def test_admission_limit_sheds_in_microseconds_and_wastes_nothing():
    # limit = slots + throughput x (budget - service) = 2 + 20/s x (0.25 - 0.1) = 2 + 3 = 5;
    # use 4 for margin (the boundary case is a timeout).
    p = SimulatedProvider("sim", slots=2, service_s=(0.1, 0.1))
    out = asyncio.run(burst(sim_router(p, limit=4), 10))
    assert out.count("sim") == 4 and out.count("ServiceUnavailable") == 6
    assert "DeadlineExceeded" not in out and p.wasted == 0


def test_full_provider_fails_over_to_the_next_one():
    a = SimulatedProvider("A", slots=1, service_s=(0.1, 0.1))
    b = FakeProvider("B")
    r = sim_router(a, limit=1, backup=b)

    async def two():
        log1, log2 = AttemptLog(), AttemptLog()
        first = asyncio.create_task(r.complete(REQ, log1))
        await asyncio.sleep(0)                       # let the first one take A's only slot
        (_, served2) = await r.complete(REQ, log2)
        (_, served1) = await first
        return served1, served2, log2.errors
    assert asyncio.run(two()) == ("A", "B", ["A:OverCapacity"])
    assert r.in_flight == {"A": 0, "B": 0}


def test_slot_is_released_after_failure():
    a = FakeProvider("A", mode="down")
    r = Router({"fast": [a]}, rand=lambda: 0.0, max_in_flight={"A": 1})
    for _ in range(3):                               # if a failure leaked the slot, call 2 would be shed
        with pytest.raises(ServiceUnavailable):
            asyncio.run(r.complete(REQ, AttemptLog()))
    assert len(a.calls) == 6 and r.in_flight["A"] == 0   # 3 requests x (call + retry)


def test_stream_holds_its_slot_until_the_stream_ends():
    a = FakeProvider("A", words=3)
    app = create_app(KEYS, routes={"fast": [a]}, max_in_flight={"A": 1})
    with TestClient(app) as client:
        for _ in range(2):                           # a leaked slot would shed the second stream
            with client.stream("POST", "/v1/chat/completions", json=stream_body(50),
                               headers=auth("gw_test_lab_app")) as r:
                assert r.status_code == 200 and read_sse(r)[-1][1] == "[DONE]"
        assert client.app.state.router.in_flight["A"] == 0


def test_fault_injector_rates_and_error_types():
    inj = FaultInjector(FakeProvider("A"), Faults(error_rate=0.3, rate_limit_rate=0.1), seed=1)
    errors = limited = ok = 0

    async def go():
        nonlocal errors, limited, ok
        for _ in range(1000):
            try:
                await inj.complete(REQ)
                ok += 1
            except ProviderRateLimited:
                limited += 1
            except ProviderError:
                errors += 1
    asyncio.run(go())
    assert 250 < errors < 350 and 70 < limited < 130 and errors + limited + ok == 1000
    assert inj.name == "A" and inj.injected == {"error": errors, "rate_limit": limited, "hang": 0}


def test_faults_can_be_switched_on_mid_run():
    inj = FaultInjector(FakeProvider("A"))
    asyncio.run(inj.complete(REQ))                   # healthy
    inj.faults.error_rate = 1.0
    with pytest.raises(ProviderError):
        asyncio.run(inj.complete(REQ))


def test_shed_plus_backup_timeout_is_503_not_504():
    # A is full (shed), B times out. A was never tried, so "every provider timed out" is false:
    # the honest status is 503 (no capacity, retry later), not 504.
    a, b = FakeProvider("A"), FakeProvider("B", mode="slow", delay=2.0)
    r = Router({"fast": [a, b]}, deadline_s=0.6, attempt_timeout_s=0.25, min_attempt_s=0.1,
               rand=lambda: 0.0, max_in_flight={"A": 0})
    with pytest.raises(ServiceUnavailable):
        asyncio.run(r.complete(REQ, AttemptLog()))
    assert a.calls == []
