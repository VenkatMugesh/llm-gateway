import asyncio
import math
import random
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from gateway.breaker import CircuitBreaker
from gateway.provider_limits import ProviderLimiter
from gateway.providers.base import (
    CircuitOpen, Provider, ProviderReply, ProviderFailure, ProviderError, ProviderBadRequest,
    ProviderInvalidResponse, ProviderRateLimited, ProviderTimeout, ProviderConfigError,
)
from gateway.schemas import ChatRequest

RETRYABLE = (ProviderError, ProviderInvalidResponse)
COUNTS_IN_BREAKER = (ProviderError, ProviderInvalidResponse, ProviderTimeout, ProviderConfigError)
# The provider rejected or never processed these, so it counted no tokens: give them back.
# Timeout, invalid body and cancel keep the reservation: the provider may have generated (and counted) it.
NOT_PROCESSED = (ProviderError, ProviderRateLimited, ProviderBadRequest, ProviderConfigError)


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
    attempts: list[dict] = field(default_factory=list)  # one per real call: provider, ms, outcome

    def attempt(self, provider: str, started: float, outcome: str) -> None:
        self.attempts.append({"provider": provider, "outcome": outcome,
                              "ms": round((time.perf_counter() - started) * 1000, 1)})


def _admit(breaker: CircuitBreaker | None, log: AttemptLog, name: str) -> None:
    if breaker is None:
        return
    try:
        breaker.before_call()
    except CircuitOpen:
        log.errors.append(f"{name}:CircuitOpen")
        raise


def _record(breaker: CircuitBreaker | None, exc: BaseException | None) -> None:
    if breaker is None:
        return
    if exc is None:
        breaker.record_success()
    elif isinstance(exc, COUNTS_IN_BREAKER):
        breaker.record_failure()
    else:
        breaker.record_ignored()          # 429, 400, cancelled: says nothing about health


async def call_with_retry(
    provider: Provider, req: ChatRequest, *,
    deadline: Deadline, budget: RetryBudget, cooldowns: Cooldowns, log: AttemptLog,
    breaker: CircuitBreaker | None = None, attempt_timeout: float | None = None,
    call: Callable[[], Awaitable] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rand: Callable[[], float] = random.random,
    max_attempts: int = 2, base_delay: float = 0.5, max_delay: float = 0.5,
    min_attempt_s: float = 0.5,
    limiter: ProviderLimiter | None = None, priority: str = "normal", reserve_tokens: int = 0,
) -> ProviderReply:
    """Returns whatever `call` returns (a ProviderReply by default)."""
    wait = cooldowns.remaining(provider.name)
    if wait > 0:                                      # still cooling: don't call at all
        log.errors.append(f"{provider.name}:CoolingDown")
        raise ProviderRateLimited(provider.name, "cooling down", retry_after=wait)

    _admit(breaker, log, provider.name)               # CircuitOpen: not called, no deposit
    call = call or (lambda: provider.complete(req))   # streaming passes "open stream, get first event"
    budget.deposit()
    attempt = 1
    while True:
        limit = None if attempt_timeout is None else min(attempt_timeout, deadline.remaining())
        if limiter is not None:                       # every attempt is a request the provider counts
            wait = limiter.try_take(reserve_tokens, priority)
            if wait:
                e = ProviderRateLimited(provider.name, "gateway limit for this provider reached",
                                        retry_after=wait)
                _record(breaker, e)                   # not called: frees the probe slot if we held it
                log.errors.append(f"{provider.name}:OverLimit")
                raise e                               # router fails over, as for a real 429
        try:
            started = time.perf_counter()
            try:
                try:
                    async with asyncio.timeout(limit):     # per-attempt budget
                        reply = await call()
                except TimeoutError as e:
                    if isinstance(e, ProviderFailure):     # the SDK's own timeout: already typed
                        raise
                    raise ProviderTimeout(provider.name, f"no answer within {limit:.2f}s") from e
            except BaseException as e:
                log.attempt(provider.name, started, type(e).__name__)
                if limiter is not None and isinstance(e, NOT_PROCESSED):
                    limiter.refund_tokens(reserve_tokens)
                raise
            log.attempt(provider.name, started, "ok")
            if limiter is not None:
                limiter.on_success()
                if isinstance(reply, ProviderReply):  # a stream settles at its end, in the app
                    limiter.settle(reserve_tokens, reply.input_tokens + reply.output_tokens)
        except ProviderRateLimited as e:
            _record(breaker, e)
            log.errors.append(f"{provider.name}:{type(e).__name__}")
            if limiter is not None:
                limiter.on_rate_limited()             # slow down; don't block the provider outright
            else:
                cooldowns.block(provider.name, e.retry_after)
            raise
        except RETRYABLE as e:
            _record(breaker, e)                       # every call counts, retried or not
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
            _admit(breaker, log, provider.name)       # the failure may have opened it
        except ProviderFailure as e:                  # timeout, bad request, config
            _record(breaker, e)
            log.errors.append(f"{provider.name}:{type(e).__name__}")
            raise
        except BaseException as e:                    # cancelled (client left): free the probe
            _record(breaker, e)
            raise
        else:
            _record(breaker, None)
            return reply
