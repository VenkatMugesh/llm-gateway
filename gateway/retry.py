import asyncio
import math
import random
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from gateway.providers.base import (
    Provider, ProviderReply, ProviderFailure, ProviderError,
    ProviderInvalidResponse, ProviderRateLimited,
)
from gateway.schemas import ChatRequest

RETRYABLE = (ProviderError, ProviderInvalidResponse)


class Deadline:
    """Whole-request time limit (3 s). Day 18 adds the per-attempt budget."""
    def __init__(self, total_s: float, clock: Callable[[], float] = time.monotonic):
        self.clock = clock
        self.ends_at = clock() + total_s

    def remaining(self) -> float:
        return max(0.0, self.ends_at - self.clock())


class RetryBudget:
    """Retries may add at most `ratio` extra load. Integer tenths avoid float drift."""
    def __init__(self, ratio: float = 0.1, capacity_retries: int = 10):
        self.cost = round(1 / ratio)                  # 10 deposits pay for 1 retry
        self.capacity = capacity_retries * self.cost
        self.units = self.capacity                    # start full: small bursts can retry

    def deposit(self) -> None:                        # once per first attempt
        self.units = min(self.capacity, self.units + 1)

    def try_spend(self) -> bool:                      # once per retry
        if self.units >= self.cost:
            self.units -= self.cost
            return True
        return False


class Cooldowns:
    """Honours a provider's Retry-After: skip that provider until the time passes."""
    DEFAULT_S = 1.0          # 429 without Retry-After
    MAX_S = 60.0             # never trust a huge header blindly

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self.clock = clock
        self.until: dict[str, float] = {}

    def block(self, provider: str, retry_after: float | None) -> None:
        seconds = self.DEFAULT_S if retry_after is None else min(retry_after, self.MAX_S)
        self.until[provider] = max(self.until.get(provider, 0.0), self.clock() + seconds)

    def remaining(self, provider: str) -> float:
        return max(0.0, self.until.get(provider, 0.0) - self.clock())


@dataclass
class AttemptLog:
    retries: int = 0
    errors: list[str] = field(default_factory=list)   # "provider:ErrorType"


async def call_with_retry(
    provider: Provider, req: ChatRequest, *,
    deadline: Deadline, budget: RetryBudget, cooldowns: Cooldowns, log: AttemptLog,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rand: Callable[[], float] = random.random,
    max_attempts: int = 2, base_delay: float = 0.5, max_delay: float = 0.5,
    min_attempt_s: float = 0.5,
) -> ProviderReply:
    wait = cooldowns.remaining(provider.name)
    if wait > 0:                                      # still cooling: don't call at all
        log.errors.append(f"{provider.name}:CoolingDown")
        raise ProviderRateLimited(provider.name, "cooling down", retry_after=wait)

    budget.deposit()
    attempt = 1
    while True:
        try:
            return await provider.complete(req)
        except ProviderRateLimited as e:
            log.errors.append(f"{provider.name}:{type(e).__name__}")
            cooldowns.block(provider.name, e.retry_after)
            raise
        except RETRYABLE as e:
            log.errors.append(f"{provider.name}:{type(e).__name__}")
            if attempt >= max_attempts:
                raise
            delay = rand() * min(max_delay, base_delay * 2 ** (attempt - 1))   # full jitter
            if deadline.remaining() - delay < min_attempt_s:
                raise                                 # no time left for a useful retry
            if not budget.try_spend():
                raise                                 # budget empty: fail over now
            log.retries += 1
            await sleep(delay)
            attempt += 1
        except ProviderFailure as e:                  # timeout, bad request, config
            log.errors.append(f"{provider.name}:{type(e).__name__}")
            raise
