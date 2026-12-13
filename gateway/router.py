import asyncio
import math
import random
import time
from typing import AsyncIterator, Awaitable, Callable

from gateway.breaker import CircuitBreaker
from gateway.limits import estimate_tokens
from gateway.provider_limits import ProviderLimiter, ProviderLimits
from gateway.errors import BadGateway, BadRequest, DeadlineExceeded, GatewayError, ServiceUnavailable
from gateway.providers.base import (
    CircuitOpen, Delta, Done, StreamEvent, Provider, ProviderBadRequest, ProviderConfigError, ProviderError,
    ProviderInvalidResponse, ProviderRateLimited, ProviderReply, ProviderTimeout,
)
from gateway.retry import AttemptLog, Cooldowns, Deadline, RetryBudget, call_with_retry
from gateway.schemas import ChatRequest


class Router:
    """Alias -> ordered providers. Tries each in order within one deadline; applies the error policy."""

    def __init__(self, routes: dict[str, list[Provider]], *,
                 deadline_s: float = 3.0, attempt_timeout_s: float = 1.5, min_attempt_s: float = 0.5,
                 clock: Callable[[], float] = time.monotonic,
                 breaker_clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 rand: Callable[[], float] = random.random,
                 limits: dict[str, ProviderLimits] | None = None,
                 attempt_timeouts: dict[str, float] | None = None,
                 max_in_flight: dict[str, int] | None = None):
        self.routes = routes
        self.deadline_s = deadline_s
        self.attempt_timeout_s = attempt_timeout_s
        self.min_attempt_s = min_attempt_s
        self.clock = clock
        self.sleep = sleep
        self.rand = rand
        self.providers = {p.name: p for ps in routes.values() for p in ps}
        names = set(self.providers)
        self.breakers = {n: CircuitBreaker(n, clock=breaker_clock) for n in names}   # one per provider
        self.budgets = {n: RetryBudget() for n in names}                            # one per provider
        self.cooldowns = Cooldowns(breaker_clock)
        self.limiters = {n: ProviderLimiter(n, lim, breaker_clock)            # one per provider
                         for n, lim in (limits or {}).items() if n in names}
        self.attempt_timeouts = attempt_timeouts or {}   # per provider; set above its normal p99
        self.max_in_flight = max_in_flight or {}         # admission limit per provider (load shedding)
        self.in_flight = {n: 0 for n in names}

    def _try_enter(self, provider: str) -> bool:
        """Admission: is there room for one more call in flight at this provider? No await inside,
        so on one event loop nothing can run between the check and the increment."""
        limit = self.max_in_flight.get(provider)
        if limit is not None and self.in_flight[provider] >= limit:
            return False
        self.in_flight[provider] += 1
        return True

    def release(self, provider: str) -> None:
        self.in_flight[provider] -= 1

    @staticmethod
    def reservation(req: ChatRequest) -> int:
        return estimate_tokens(req) + req.max_tokens

    def settle_stream(self, provider: str, req: ChatRequest, actual_tokens: int) -> None:
        if provider in self.limiters:
            self.limiters[provider].settle(self.reservation(req), actual_tokens)

    async def complete(self, req: ChatRequest, log: AttemptLog,
                       priority: str = "normal") -> tuple[ProviderReply, str]:
        return await self._try_routes(req, log, lambda p: None, priority, stream=False)

    async def open_stream(self, req: ChatRequest, log: AttemptLog, priority: str = "normal"
                          ) -> tuple[StreamEvent, AsyncIterator[StreamEvent], str]:
        """Fail over until some provider produces its FIRST event. After that we are committed:
        the caller has sent 200, so later failures can only be reported inside the stream."""
        def opener(p):
            async def first_event():
                agen = p.stream(req)
                try:
                    return await anext(agen), agen
                except BaseException:
                    await agen.aclose()           # don't leave a half-open upstream stream behind
                    raise
            return first_event
        (first, agen), name = await self._try_routes(req, log, opener, priority, stream=True)
        return first, agen, name      # the caller must call release(name) when the stream ends

    async def _try_routes(self, req: ChatRequest, log: AttemptLog, make_call, priority: str = "normal",
                          stream: bool = False):
        deadline = Deadline(self.deadline_s, self.clock)
        seen: set[str] = set()
        waits: list[float] = []
        route = self.routes[req.model]
        if priority == "low":
            route = route[:1]                         # batch never fails over: the backup is for live traffic
        reserve = self.reservation(req)
        for p in route:
            if deadline.remaining() <= 0:
                break
            if not self._try_enter(p.name):          # full: shed here in microseconds, don't queue
                seen.add("unavailable")
                log.errors.append(f"{p.name}:OverCapacity")
                continue
            keep_slot = False
            try:
                reply = await call_with_retry(
                    p, req, deadline=deadline, budget=self.budgets[p.name], cooldowns=self.cooldowns,
                    log=log, breaker=self.breakers[p.name],
                    attempt_timeout=self.attempt_timeouts.get(p.name, self.attempt_timeout_s),
                    sleep=self.sleep, rand=self.rand, min_attempt_s=self.min_attempt_s,
                    call=make_call(p), limiter=self.limiters.get(p.name), priority=priority,
                    reserve_tokens=reserve)
                keep_slot = stream                    # a stream keeps its slot until its last event
                return reply, p.name
            except ProviderBadRequest as e:           # the request is wrong: never fail over
                raise BadRequest(f"provider rejected the request: {e}") from e
            except (CircuitOpen, ProviderRateLimited) as e:
                seen.add("unavailable")               # not called, or quota used up: fail over
                if e.retry_after is not None:
                    waits.append(e.retry_after)
            except ProviderTimeout:
                seen.add("timeout")
            except ProviderInvalidResponse:
                seen.add("invalid")
            except ProviderConfigError:
                seen.add("config")
            except ProviderError:
                seen.add("error")
            finally:
                if not keep_slot:
                    self.release(p.name)
        raise self._final_error(deadline, seen, waits)

    @staticmethod
    def _final_error(deadline: Deadline, seen: set[str], waits: list[float]) -> GatewayError:
        if deadline.remaining() <= 0 or seen == {"timeout"}:
            return DeadlineExceeded("no provider answered within the deadline")
        if "invalid" in seen:
            return BadGateway("a provider answered, but no provider produced a usable response")
        if seen == {"config"}:
            return GatewayError("provider configuration error")                  # 500: our fault
        retry_after = max(1, math.ceil(min(waits))) if waits else 1
        return ServiceUnavailable("no provider available right now", retry_after=retry_after)
