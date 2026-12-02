import math
import time
from typing import Callable

from gateway.config import Tenant
from gateway.errors import RateLimited, BadRequest
from gateway.schemas import ChatRequest


class TokenBucket:
    def __init__(self, capacity: float, refill_per_s: float,
                 clock: Callable[[], float] = time.monotonic):
        self.capacity = capacity
        self.refill_per_s = refill_per_s
        self.clock = clock
        self.tokens = capacity
        self.updated = clock()

    def _refill(self) -> None:
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.refill_per_s)
        self.updated = now

    def try_acquire(self, n: float) -> float:
        """Take n tokens. Returns 0.0 on success, else seconds until n would fit."""
        self._refill()
        if self.tokens >= n:
            self.tokens -= n
            return 0.0
        return (n - self.tokens) / self.refill_per_s

    def adjust(self, delta: float) -> None:
        """+delta refunds unused tokens; -delta charges extra (may go below 0)."""
        self._refill()
        self.tokens = min(self.capacity, self.tokens + delta)


def estimate_tokens(req: ChatRequest) -> int:
    """Deliberately high: ASCII ~4 chars/token, any other char = 1 token."""
    total = 0
    for m in req.messages:
        ascii_chars = sum(1 for ch in m.content if ch.isascii())
        total += math.ceil(ascii_chars / 4) + (len(m.content) - ascii_chars) + 4  # +4 per message overhead
    return total


class TenantLimiter:
    def __init__(self, tenant: Tenant, clock: Callable[[], float] = time.monotonic):
        self.tenant = tenant
        self.rpm = TokenBucket(tenant.rpm, tenant.rpm / 60, clock)
        self.tpm = TokenBucket(tenant.tpm, tenant.tpm / 60, clock)

    def check_rpm(self) -> None:
        wait = self.rpm.try_acquire(1)
        if wait:
            raise RateLimited(f"tenant '{self.tenant.id}' is over its requests-per-minute limit",
                              retry_after=max(1, math.ceil(wait)))

    def reserve_tpm(self, req: ChatRequest) -> int:
        need = estimate_tokens(req) + req.max_tokens
        if need > self.tpm.capacity:
            raise BadRequest(f"request needs ~{need} tokens; tenant limit is "
                             f"{self.tenant.tpm}/min, so it can never fit")
        wait = self.tpm.try_acquire(need)
        if wait:
            raise RateLimited(f"tenant '{self.tenant.id}' is over its tokens-per-minute limit",
                              retry_after=max(1, math.ceil(wait)))
        return need

    def settle_tpm(self, reserved: int, actual: int) -> None:
        self.tpm.adjust(reserved - actual)

    def refund_tpm(self, reserved: int) -> None:
        self.tpm.adjust(reserved)
