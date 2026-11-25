from dataclasses import dataclass
from typing import Protocol

from gateway.schemas import ChatRequest


@dataclass(frozen=True)
class ProviderReply:
    text: str
    finish_reason: str
    input_tokens: int
    output_tokens: int


class Provider(Protocol):
    name: str                                    # e.g. "groq-qwen"
    price_in: float                              # $ per million input tokens
    price_out: float                             # $ per million output tokens

    async def complete(self, req: ChatRequest) -> ProviderReply:
        """Return a reply, or raise ProviderError, ProviderBadRequest,
        ProviderRateLimited or TimeoutError. Never anything else."""
        ...