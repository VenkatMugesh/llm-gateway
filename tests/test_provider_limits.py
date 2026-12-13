import asyncio

import pytest
from fastapi.testclient import TestClient

from gateway.app import create_app
from gateway.errors import ServiceUnavailable
from gateway.provider_limits import ProviderLimiter, ProviderLimits
from gateway.providers.fake import FakeProvider
from gateway.retry import AttemptLog
from gateway.router import Router
from gateway.schemas import ChatRequest
from tests.test_auth_limits import KEYS, auth, body
from tests.test_streaming import read_sse, stream_body

REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20)
RESERVE = 6 + 20            # estimate("hi there") = ceil(8/4) + 4 per message = 6, plus max_tokens
BIG_TPM = 1_000_000          # tests about requests use a token limit that never binds


class FakeClock:
    def __init__(self):
        self.t = 1000.0
    def __call__(self) -> float:
        return self.t


def router(a, b, clock, limits, **kw):
    # Same scaled-down timings as test_router: deadline 0.6 s, attempt 0.25 s, no jitter.
    return Router({"fast": [a, b]}, deadline_s=0.6, attempt_timeout_s=0.25, min_attempt_s=0.1,
                  breaker_clock=clock, rand=lambda: 0.0, limits=limits, **kw)


def run(r, priority="normal"):
    log = AttemptLog()
    _, served = asyncio.run(r.complete(REQ, log, priority))
    return served, log


# ---------- the limiter on its own ----------

def test_limiter_stops_at_95_percent_and_says_how_long():
    clock = FakeClock()
    lim = ProviderLimiter("A", ProviderLimits(rpm=20, tpm=BIG_TPM), clock)   # 20 x 0.95 = 19
    # "high" may use the whole bucket; the priority test below covers the others.
    assert all(lim.try_take(1, "high") == 0.0 for _ in range(19))
    wait = lim.try_take(1, "high")
    assert wait == pytest.approx(1 / (19 / 60))     # one request refills in 60/19 = 3.16 s
    clock.t += 3.2
    assert lim.try_take(1, "high") == 0.0


def test_refusal_takes_nothing_from_either_bucket():
    clock = FakeClock()
    lim = ProviderLimiter("A", ProviderLimits(rpm=100, tpm=1_000), clock)    # 95 req, 950 tokens
    assert lim.try_take(900, "high") == 0.0
    assert lim.try_take(100, "high") > 0              # tokens short: 50 left
    assert lim.requests.tokens == 94                  # the refused attempt did not use a request


def test_priority_keeps_headroom_for_higher_tenants():
    clock = FakeClock()
    lim = ProviderLimiter("A", ProviderLimits(rpm=20, tpm=BIG_TPM), clock)   # 19 requests
    low = sum(1 for _ in range(30) if lim.try_take(1, "low") == 0.0)
    normal = sum(1 for _ in range(30) if lim.try_take(1, "normal") == 0.0)
    high = sum(1 for _ in range(30) if lim.try_take(1, "high") == 0.0)
    # low must leave 9.5 behind: 19 -> 10 (9 taken). normal must leave 3.8: 10 -> 4 (6 taken).
    # high may use the rest: 4.
    assert (low, normal, high) == (9, 6, 4)


def test_real_429_halves_the_rate_and_successes_bring_it_back():
    clock = FakeClock()
    lim = ProviderLimiter("A", ProviderLimits(rpm=600, tpm=BIG_TPM), clock)  # 570/min = 9.5/s
    lim.on_rate_limited()
    assert lim.factor == 0.5 and lim.requests.refill_per_s == pytest.approx(4.75)
    # Bucket emptied. High needs 1 request back: 1 / 4.75 = 0.21 s.
    # Normal must also rebuild its 20% headroom (114 of 570): (1 + 114) / 4.75 = 24.2 s.
    assert lim.try_take(1, "high") == pytest.approx(1 / 4.75)
    assert lim.try_take(1, "normal") == pytest.approx(115 / 4.75)
    for _ in range(25):                                 # +0.02 each
        lim.on_success()
    assert lim.factor == 1.0 and lim.requests.refill_per_s == pytest.approx(9.5)


# ---------- the limiter inside the router ----------

def test_overflow_goes_to_backup_before_primary_says_429():
    clock = FakeClock()
    a, b = FakeProvider("A"), FakeProvider("B")
    # 4 x 0.95 = 3.8; normal keeps 20% (0.76) behind: 3.8 -> 2.8 -> 1.8 -> 0.8, so 3 requests.
    r = router(a, b, clock, {"A": ProviderLimits(rpm=4, tpm=BIG_TPM)})
    served = [run(r)[0] for _ in range(5)]
    assert served == ["A", "A", "A", "B", "B"]
    assert a.calls == ["ok", "ok", "ok"]              # A was never asked for a 4th: no 429 from A
    _, log = run(r)
    assert log.errors == ["A:OverLimit"] and log.attempts[0]["provider"] == "B"


def test_without_limiter_one_429_blocks_primary_for_its_retry_after():
    """The Mock 3 flaw, kept as a test so the old behaviour stays documented."""
    clock = FakeClock()
    a = FakeProvider("A", script=["rate_limited"], retry_after=30)
    b = FakeProvider("B")
    r = router(a, b, clock, limits=None)
    assert [run(r)[0] for _ in range(4)] == ["B"] * 4  # 1 real 429, then 3 skipped for 30 s
    clock.t += 29
    assert run(r)[0] == "B"
    assert a.calls == ["rate_limited"]


def test_with_limiter_a_429_slows_primary_instead_of_blocking_it():
    clock = FakeClock()
    a = FakeProvider("A", script=["rate_limited"], retry_after=30)
    b = FakeProvider("B")
    r = router(a, b, clock, {"A": ProviderLimits(rpm=600, tpm=BIG_TPM)})
    assert run(r)[0] == "B"                           # A said 429: bucket emptied, rate halved
    assert run(r, "high")[0] == "B"                   # same instant: nothing refilled yet
    clock.t += 0.3                                     # 0.3 x 4.75/s = 1.4 requests refilled
    assert run(r, "high")[0] == "A"                    # high is back on A after 0.3 s, not 30 s
    assert run(r, "normal")[0] == "B"                  # normal waits for its 20% headroom
    clock.t += 24.5
    assert run(r, "normal")[0] == "A"                  # ~24 s at half rate, then normal is back
    assert r.limiters["A"].factor == pytest.approx(0.54)   # two successes: 0.5 + 2 x 0.02


def test_low_priority_never_fails_over():
    clock = FakeClock()
    a, b = FakeProvider("A", mode="down"), FakeProvider("B")
    r = router(a, b, clock, limits=None)
    with pytest.raises(ServiceUnavailable):
        run(r, priority="low")
    assert b.calls == []                              # the backup is kept for live traffic
    assert run(r, priority="normal")[0] == "B"


def test_per_provider_attempt_budget():
    clock = FakeClock()
    # A's normal reply takes 0.35 s: above the default 0.25 s budget, below its own 0.45 s.
    a, b = FakeProvider("A", mode="slow", delay=0.35), FakeProvider("B")
    assert run(router(a, b, clock, None))[0] == "B"
    a2, b2 = FakeProvider("A", mode="slow", delay=0.35), FakeProvider("B")
    assert run(router(a2, b2, clock, None, attempt_timeouts={"A": 0.45}))[0] == "A"


def test_tokens_settle_to_actual_and_refund_when_provider_failed():
    clock = FakeClock()
    a, b = FakeProvider("A", mode="down"), FakeProvider("B")
    lims = {"A": ProviderLimits(rpm=100, tpm=10_000), "B": ProviderLimits(rpm=100, tpm=10_000)}
    r = router(a, b, clock, lims)
    assert run(r)[0] == "B"
    la, lb = r.limiters["A"], r.limiters["B"]
    assert (la.requests.tokens, la.tokens.tokens) == (93, 9_500)  # 2 attempts counted, tokens back
    assert (lb.requests.tokens, lb.tokens.tokens) == (94, 9_500 - 5)  # settled: 2 in + 3 out


# ---------- through the app ----------

def test_stream_settles_provider_tokens_and_providers_endpoint_shows_limiter():
    clock = FakeClock()
    a, b = FakeProvider("A", words=4), FakeProvider("B")
    app = create_app(KEYS, clock=clock, routes={"fast": [a, b]},
                     provider_limits={"A": ProviderLimits(rpm=100, tpm=10_000)})
    with TestClient(app) as client:
        with client.stream("POST", "/v1/chat/completions", json=stream_body(100),
                           headers=auth("gw_test_lab_app")) as resp:
            events = read_sse(resp)
        assert events[-1][1] == "[DONE]"
        lim = client.app.state.router.limiters["A"]
        assert lim.tokens.tokens == 9_500 - 6           # reserved 106, actual 2 in + 4 out
        stats = client.get("/v1/providers", headers=auth("gw_test_acme_view")).json()
        assert stats["A"]["limiter"] == {"requests_left": 94.0, "tokens_left": 9_494, "rate_factor": 1.0}


def test_limiter_refusal_frees_the_breaker_probe():
    """Half-open allows one probe. If the limiter refuses the probe and the slot isn't freed,
    probe_in_flight stays True and the provider is never tried again."""
    clock = FakeClock()
    a, b = FakeProvider("A"), FakeProvider("B")
    r = router(a, b, clock, {"A": ProviderLimits(rpm=600, tpm=BIG_TPM)})
    r.breakers["A"]._open()
    clock.t += 30                                      # cooldown over: next request is the probe
    r.limiters["A"].on_rate_limited()                  # ...but A's bucket is empty
    assert run(r, "high")[0] == "B"
    assert r.breakers["A"].probe_in_flight is False
    clock.t += 1                                        # 4.75 requests refilled
    assert run(r, "high")[0] == "A" and r.breakers["A"].state == "closed"


def test_rate_change_credits_time_so_far_at_the_old_rate():
    clock = FakeClock()
    lim = ProviderLimiter("A", ProviderLimits(rpm=600, tpm=BIG_TPM), clock)
    lim.on_rate_limited()                              # empty, 4.75/s
    clock.t += 2                                        # 2 s pass at 4.75/s = 9.5 requests
    lim.on_success()                                    # rate rises to 0.52 x 9.5 = 4.94/s from now on
    lim.requests._refill()
    assert lim.requests.tokens == pytest.approx(9.5)    # not 2 x 4.94 = 9.88
