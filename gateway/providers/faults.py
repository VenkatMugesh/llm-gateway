"""Fault injection: wrap any provider (fake or real) and make it fail on purpose, at set rates.

Used by the load test to check that retries, breakers, failover and the limiter behave as
designed when a provider goes bad. The rates can be changed while traffic is running."""
import asyncio
import random
from dataclasses import dataclass

from gateway.providers.base import Provider, ProviderError, ProviderRateLimited
from gateway.schemas import ChatRequest


@dataclass
class Faults:
    error_rate: float = 0.0          # share of calls that fail like a 500
    rate_limit_rate: float = 0.0     # share that fail like a 429
    hang_rate: float = 0.0           # share that never answer (only our timeout ends them)
    extra_latency_s: float = 0.0     # added to every call that goes through


class FaultInjector:
    def __init__(self, inner: Provider, faults: Faults | None = None, seed: int = 0):
        self.inner = inner
        self.faults = faults or Faults()
        self.rng = random.Random(seed)
        self.name, self.price_in, self.price_out = inner.name, inner.price_in, inner.price_out
        self.injected: dict[str, int] = {"error": 0, "rate_limit": 0, "hang": 0}

    async def _maybe_fail(self) -> None:
        f, r = self.faults, self.rng.random()
        if f.extra_latency_s:
            await asyncio.sleep(f.extra_latency_s)
        if r < f.error_rate:
            self.injected["error"] += 1
            raise ProviderError(self.name, "injected 500")
        if r < f.error_rate + f.rate_limit_rate:
            self.injected["rate_limit"] += 1
            raise ProviderRateLimited(self.name, "injected 429", retry_after=1.0)
        if r < f.error_rate + f.rate_limit_rate + f.hang_rate:
            self.injected["hang"] += 1
            await asyncio.sleep(3600)

    async def complete(self, req: ChatRequest):
        await self._maybe_fail()
        return await self.inner.complete(req)

    async def stream(self, req: ChatRequest):
        await self._maybe_fail()                  # fails before the first event, like a real 500
        async for event in self.inner.stream(req):
            yield event
