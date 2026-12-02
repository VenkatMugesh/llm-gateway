import asyncio

from gateway.schemas import ChatRequest
from gateway.providers.base import (
    ProviderReply, ProviderError, ProviderRateLimited,
    ProviderBadRequest, ProviderInvalidResponse,
)

OUTCOMES = {"ok", "down", "slow", "rate_limited", "bad_request", "invalid"}


class FakeProvider:
    def __init__(self, name: str, mode: str = "ok", script: list[str] | None = None,
                 delay: float = 0.0, retry_after: float | None = None,
                 price_in: float = 0.30, price_out: float = 0.60):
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

        words = sum(len(m.content.split()) for m in req.messages)
        return ProviderReply(text=f"reply from {self.name}", finish_reason="stop",
                             input_tokens=words, output_tokens=3)
