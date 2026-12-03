import asyncio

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
