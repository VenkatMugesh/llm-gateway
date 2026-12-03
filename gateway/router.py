import asyncio
import math
import random
import time
from typing import AsyncIterator, Awaitable, Callable

from gateway.breaker import CircuitBreaker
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
                 rand: Callable[[], float] = random.random):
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

    async def complete(self, req: ChatRequest, log: AttemptLog) -> tuple[ProviderReply, str]:
        return await self._try_routes(req, log, lambda p: None)

    async def open_stream(self, req: ChatRequest, log: AttemptLog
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
        (first, agen), name = await self._try_routes(req, log, opener)
        return first, agen, name

    async def _try_routes(self, req: ChatRequest, log: AttemptLog, make_call):
        deadline = Deadline(self.deadline_s, self.clock)
        seen: set[str] = set()
        waits: list[float] = []
        for p in self.routes[req.model]:
            if deadline.remaining() <= 0:
                break
            try:
                reply = await call_with_retry(
                    p, req, deadline=deadline, budget=self.budgets[p.name], cooldowns=self.cooldowns,
                    log=log, breaker=self.breakers[p.name], attempt_timeout=self.attempt_timeout_s,
                    sleep=self.sleep, rand=self.rand, min_attempt_s=self.min_attempt_s,
                    call=make_call(p))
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
