import asyncio
import pytest

from gateway.providers.base import ProviderError, ProviderBadRequest, ProviderRateLimited
from gateway.providers.fake import FakeProvider
from gateway.retry import AttemptLog, Cooldowns, Deadline, RetryBudget, call_with_retry
from gateway.schemas import ChatRequest

REQ = ChatRequest(model="fast", messages=[{"role": "user", "content": "hi there"}], max_tokens=20)


class FakeTime:
    """One fake for both clock and sleep, so the deadline sees slept time."""
    def __init__(self):
        self.t = 100.0
        self.slept: list[float] = []
    def __call__(self) -> float:
        return self.t
    async def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s


def run(provider, ft, *, budget=None, cooldowns=None, deadline_s=3.0, rand=lambda: 0.5):
    log = AttemptLog()
    coro = call_with_retry(provider, REQ, deadline=Deadline(deadline_s, ft),
                           budget=budget or RetryBudget(), cooldowns=cooldowns or Cooldowns(ft),
                           log=log, sleep=ft.sleep, rand=rand)
    return asyncio.run(coro), log


def test_down_then_ok_retries_once():
    ft = FakeTime()
    p = FakeProvider("A", script=["down"])
    reply, log = run(p, ft)
    assert reply.text == "reply from A"
    assert (p.calls, log.retries, log.errors, ft.slept) == (["down", "ok"], 1, ["A:ProviderError"], [0.25])


def test_down_twice_raises_after_two_calls():
    ft = FakeTime()
    p = FakeProvider("A", mode="down")
    with pytest.raises(ProviderError):
        run(p, ft)
    assert p.calls == ["down", "down"]


def test_bad_request_never_retried():
    ft = FakeTime()
    p = FakeProvider("A", mode="bad_request")
    with pytest.raises(ProviderBadRequest):
        run(p, ft)
    assert p.calls == ["bad_request"]


def test_429_sets_cooldown_and_next_call_skips_provider():
    ft = FakeTime()
    cd = Cooldowns(ft)
    p = FakeProvider("A", script=["rate_limited"], retry_after=7)
    with pytest.raises(ProviderRateLimited):
        run(p, ft, cooldowns=cd)
    ft.t += 2
    with pytest.raises(ProviderRateLimited) as ei:
        run(p, ft, cooldowns=cd)
    assert ei.value.retry_after == 5.0
    assert p.calls == ["rate_limited"]               # second request never reached A
    ft.t += 5
    reply, _ = run(p, ft, cooldowns=cd)
    assert p.calls == ["rate_limited", "ok"]


def test_retry_after_default_and_cap():
    ft = FakeTime()
    cd = Cooldowns(ft)
    cd.block("A", None)
    cd.block("B", 86_400)
    assert (cd.remaining("A"), cd.remaining("B")) == (1.0, 60.0)


def test_no_retry_when_deadline_too_short():
    ft = FakeTime()
    budget = RetryBudget()
    p = FakeProvider("A", mode="down")
    with pytest.raises(ProviderError):
        run(p, ft, budget=budget, deadline_s=0.6)    # 0.6 - 0.25 = 0.35 < 0.5
    assert p.calls == ["down"]
    assert budget.units == budget.capacity           # deadline checked before spending


def test_budget_float_safe():
    b = RetryBudget(ratio=0.1, capacity_retries=10)
    b.units = 0
    for _ in range(9):
        b.deposit()
    assert b.try_spend() is False
    b.deposit()                                      # 10th deposit: exactly one retry
    assert b.try_spend() is True


def test_outage_load_with_budget():
    ft = FakeTime()
    budget = RetryBudget(ratio=0.1, capacity_retries=10)
    p = FakeProvider("A", mode="down")
    for _ in range(500):                             # 500 requests during a full outage
        try:
            run(p, ft, budget=budget)
        except ProviderError:
            pass
    # 100 units at start + 499 deposits (the first deposit is lost: bucket already full)
    # = 599 units = 59 retries. Without a budget: 1,000 calls.
    assert len(p.calls) == 559
