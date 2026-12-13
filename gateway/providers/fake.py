import asyncio
import random

from gateway.schemas import ChatRequest
from gateway.providers.base import (
    Delta, Done, ProviderReply, ProviderError, ProviderRateLimited,
    ProviderBadRequest, ProviderInvalidResponse, ProviderConfigError,
)

OUTCOMES = {"ok", "down", "slow", "rate_limited", "bad_request", "invalid", "config_error",
            "cut", "stall"}   # cut: fails after 2 deltas; stall: goes silent after 1 delta


class FakeProvider:
    def __init__(self, name: str, mode: str = "ok", script: list[str] | None = None,
                 delay: float = 0.0, retry_after: float | None = None,
                 price_in: float = 0.30, price_out: float = 0.60,
                 words: int = 6, token_delay: float = 0.0):
        for o in [mode, *(script or [])]:
            if o not in OUTCOMES:
                raise ValueError(f"unknown outcome {o!r}")
        self.name = name
        self.mode = mode
        self.script = list(script or [])       # copy: never mutate the caller's list
        self.delay = delay
        self.retry_after = retry_after
        self.price_in = price_in
        self.price_out = price_out
        self.calls: list[str] = []             # outcome of each call, in order
        self.words = words                     # words per streamed reply
        self.token_delay = token_delay         # pause between streamed words
        self.streams_closed = 0                # how many stream generators were closed

    async def complete(self, req: ChatRequest) -> ProviderReply:
        outcome = self.script.pop(0) if self.script else self.mode
        self.calls.append(outcome)

        if outcome == "slow":
            await asyncio.sleep(self.delay)    # cancelled by the caller's timeout
        if outcome == "down":
            raise ProviderError(self.name, "fake 500")
        if outcome == "rate_limited":
            raise ProviderRateLimited(self.name, "fake 429", self.retry_after)
        if outcome == "bad_request":
            raise ProviderBadRequest(self.name, "fake 400")
        if outcome == "invalid":
            raise ProviderInvalidResponse(self.name, "fake empty body")
        if outcome == "config_error":
            raise ProviderConfigError(self.name, "fake 401")

        words = sum(len(m.content.split()) for m in req.messages)
        return ProviderReply(text=f"reply from {self.name}", finish_reason="stop",
                             input_tokens=words, output_tokens=3)

    async def stream(self, req: ChatRequest):
        outcome = self.script.pop(0) if self.script else self.mode
        self.calls.append(outcome)
        try:
            if outcome == "slow":
                await asyncio.sleep(self.delay)            # nothing until the delay passes
            if outcome == "down":
                raise ProviderError(self.name, "fake 500")
            if outcome == "rate_limited":
                raise ProviderRateLimited(self.name, "fake 429", self.retry_after)
            if outcome == "bad_request":
                raise ProviderBadRequest(self.name, "fake 400")
            if outcome == "config_error":
                raise ProviderConfigError(self.name, "fake 401")
            for i in range(self.words):
                if outcome == "cut" and i == 2:
                    raise ProviderError(self.name, "fake connection reset mid-stream")
                if outcome == "stall" and i == 1:
                    await asyncio.sleep(3600)              # provider goes silent
                if i and self.token_delay:
                    await asyncio.sleep(self.token_delay)
                yield Delta(f"w{i} ")
            input_tokens = sum(len(m.content.split()) for m in req.messages)
            yield Done("stop", input_tokens, self.words)
        finally:
            self.streams_closed += 1                       # runs on normal end, error, or aclose()


class SimulatedProvider:
    """A provider with fixed capacity, for load tests: `slots` calls are served at once and each
    takes a random service time; extra calls wait in the provider's own queue.

    Like a real remote server, it does NOT stop when the caller gives up: a request that timed
    out on our side keeps its place in the queue and still uses a slot. That wasted work is what
    turns overload into congestion collapse."""

    def __init__(self, name: str, slots: int = 5, service_s: tuple[float, float] = (1.0, 1.5),
                 fail_rate: float = 0.0, seed: int = 0,
                 price_in: float = 0.30, price_out: float = 0.60):
        self.name = name
        self.slots = slots
        self.service_s = service_s
        self.fail_rate = fail_rate
        self.rng = random.Random(seed)             # seeded: the same run gives the same numbers
        self.price_in = price_in
        self.price_out = price_out
        self._sem: asyncio.Semaphore | None = None
        self._loop = None
        self.started = 0          # calls that got a slot
        self.finished = 0         # calls that completed their service time
        self.wasted = 0           # completed after the caller had already given up
        self.in_queue = 0
        self.max_queue = 0

    def _semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()         # one semaphore per event loop (tests use many)
        if self._loop is not loop:
            self._sem, self._loop = asyncio.Semaphore(self.slots), loop
        return self._sem

    async def complete(self, req: ChatRequest) -> ProviderReply:
        service = self.rng.uniform(*self.service_s)
        fails = self.rng.random() < self.fail_rate
        caller = {"gone": False}
        work = asyncio.ensure_future(self._work(service, fails, caller))
        try:
            return await asyncio.shield(work)    # our timeout cancels the WAIT, not the work
        except asyncio.CancelledError:
            caller["gone"] = True
            raise

    async def _work(self, service: float, fails: bool, caller: dict) -> ProviderReply:
        sem = self._semaphore()
        self.in_queue += 1
        self.max_queue = max(self.max_queue, self.in_queue)
        async with sem:
            self.in_queue -= 1
            self.started += 1
            await asyncio.sleep(service)
            self.finished += 1
            if caller["gone"]:
                self.wasted += 1
        if fails:
            raise ProviderError(self.name, "simulated 500")
        return ProviderReply(text=f"reply from {self.name}", finish_reason="stop",
                             input_tokens=10, output_tokens=20)

    async def stream(self, req: ChatRequest):
        reply = await self.complete(req)
        yield Delta(reply.text)
        yield Done(reply.finish_reason, reply.input_tokens, reply.output_tokens)
