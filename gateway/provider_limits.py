"""The gateway's own limit per provider: send at most ~95% of what the provider allows,
so overflow goes to the next provider BEFORE the provider ever says 429.

Without it, every request tries P1 first; P1's first 429 sets a cooldown and, for the whole
Retry-After, every request skips P1 and lands on P2, which is far smaller."""
import time
from dataclasses import dataclass
from typing import Callable

from gateway.limits import TokenBucket

# Share of each bucket a priority may NOT touch. Normal traffic leaves the last 20% for high;
# low (batch) leaves the last 50%. So when a provider gets tight, batch stops first, then normal.
PRIORITY_KEEP = {"high": 0.0, "normal": 0.2, "low": 0.5}


@dataclass(frozen=True, slots=True)
class ProviderLimits:
    rpm: int                    # the provider's published limit for OUR organisation
    tpm: int
    safety: float = 0.95        # aim below the limit: their clock and ours never agree exactly


class ProviderLimiter:
    MIN_FACTOR = 0.25           # never slow below a quarter of the configured rate
    DECREASE = 0.5              # a real 429: halve the rate (multiplicative decrease)
    INCREASE = 0.02             # each success: +2% of the configured rate (additive increase)

    def __init__(self, name: str, limits: ProviderLimits, clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.limits = limits
        rpm, tpm = limits.rpm * limits.safety, limits.tpm * limits.safety
        self.requests = TokenBucket(rpm, rpm / 60, clock)
        self.tokens = TokenBucket(tpm, tpm / 60, clock)
        self.base_refill = (self.requests.refill_per_s, self.tokens.refill_per_s)
        self.factor = 1.0       # 1.0 = full configured rate; lowered by 429s, raised by successes

    def try_take(self, tokens: int, priority: str = "normal") -> float:
        """Reserve one request + `tokens` for one attempt. 0.0 = taken; else seconds until it would fit.
        Both buckets are checked before either is touched, so a refusal takes nothing."""
        wait = self._wait(tokens, priority)
        if wait == 0.0:
            self.requests.tokens -= 1
            self.tokens.tokens -= tokens
        return wait

    def settle(self, reserved: int, actual: int) -> None:
        self.tokens.adjust(reserved - actual)          # the request itself stays counted

    def refund_tokens(self, reserved: int) -> None:
        self.tokens.adjust(reserved)

    def on_rate_limited(self) -> None:
        """The provider said 429 even though we stayed under our number: our number is too high
        (another app shares the org key, or their window differs). Empty the buckets and slow down."""
        self.factor = max(self.MIN_FACTOR, self.factor * self.DECREASE)
        self._apply()
        self.requests.adjust(-self.requests.tokens)   # nothing more until it refills
        self.tokens.adjust(-self.tokens.tokens)

    def on_success(self) -> None:
        if self.factor < 1.0:
            self.factor = min(1.0, self.factor + self.INCREASE)
            self._apply()

    def _apply(self) -> None:
        self.requests._refill(); self.tokens._refill()   # time so far is credited at the OLD rate
        self.requests.refill_per_s = self.base_refill[0] * self.factor
        self.tokens.refill_per_s = self.base_refill[1] * self.factor

    def _wait(self, tokens: int, priority: str) -> float:
        keep = PRIORITY_KEEP[priority]
        return max(self.requests.wait_for(1, keep * self.requests.capacity),
                   self.tokens.wait_for(tokens, keep * self.tokens.capacity))
