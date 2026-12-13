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

    def wait_for(self, n: float, keep: float = 0.0) -> float:
        """Seconds until n tokens can be taken while `keep` tokens stay behind. 0.0 = now. Takes nothing."""
        self._refill()
        short = n + keep - self.tokens
        return 0.0 if short <= 0 else short / self.refill_per_s

    def try_acquire(self, n: float, keep: float = 0.0) -> float:
        """Take n tokens, leaving at least `keep` behind. Returns 0.0 on success, else seconds to wait."""
        wait = self.wait_for(n, keep)
        if wait == 0.0:
            self.tokens -= n
        return wait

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
