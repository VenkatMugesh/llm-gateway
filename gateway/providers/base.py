from dataclasses import dataclass
from typing import AsyncIterator, Protocol

from gateway.schemas import ChatRequest


@dataclass(frozen=True, slots=True)
class ProviderReply:
    text: str
    finish_reason: str          # "stop" or "length"
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True, slots=True)
class Delta:
    """One piece of streamed text."""
    text: str


@dataclass(frozen=True, slots=True)
class Done:
    """End of a stream. Usage is None if the provider didn't report it."""
    finish_reason: str
    input_tokens: int | None
    output_tokens: int | None


StreamEvent = Delta | Done


class Provider(Protocol):
    name: str
    price_in: float             # $ per million input tokens
    price_out: float            # $ per million output tokens

    async def complete(self, req: ChatRequest) -> ProviderReply: ...

    def stream(self, req: ChatRequest) -> AsyncIterator[StreamEvent]: ...


# ---- errors: one class per row of the error policy table ----

class ProviderFailure(Exception):
    """Base for every error an adapter may raise."""
    def __init__(self, provider: str, message: str):
        super().__init__(f"{provider}: {message}")
        self.provider = provider


class ProviderError(ProviderFailure):
    """5xx or connection failure. Retry once, fail over, counts in breaker."""


class ProviderTimeout(ProviderFailure, TimeoutError):
    """The provider did not answer in time. Fail over, counts in breaker."""


class ProviderRateLimited(ProviderFailure):
    """429: our quota at this provider is used up. Fail over, breaker ignores it."""
    def __init__(self, provider: str, message: str, retry_after: float | None):
        super().__init__(provider, message)
        self.retry_after = retry_after


class ProviderBadRequest(ProviderFailure):
    """400/422: the request itself is wrong. No retry, no failover."""


class ProviderConfigError(ProviderFailure):
    """401/403/404: our key or model id is wrong. No retry; fail over; counts in breaker."""


class ProviderInvalidResponse(ProviderFailure):
    """Provider answered 200 but the body is unusable. Client sees 502 if all fail."""


class CircuitOpen(ProviderFailure):
    """The breaker for this provider is open (or its single probe is in flight). Not called."""
    def __init__(self, provider: str, retry_after: float):
        super().__init__(provider, f"circuit open, retry in {retry_after:.1f}s")
        self.retry_after = retry_after
