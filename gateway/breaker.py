import logging
import time
from collections import deque
from typing import Callable

from gateway.providers.base import CircuitOpen

log = logging.getLogger("gateway.breaker")


class CircuitBreaker:
    """Closed -> open at >= threshold failures over the last `window` calls (once min_calls seen);
    open -> half-open lazily after cooldown; half-open allows exactly one probe."""

    def __init__(self, name: str, window: int = 10, min_calls: int = 10, threshold: float = 0.5,
                 cooldown_s: float = 30.0, clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.min_calls = min_calls
        self.threshold = threshold
        self.cooldown_s = cooldown_s
        self.clock = clock
        self.results: deque[bool] = deque(maxlen=window)   # True = success
        self.state = "closed"
        self.opened_at = 0.0
        self.probe_in_flight = False
        self.transitions: list[str] = []                  # for tests and the state-change log

    def _move(self, new: str) -> None:
        self.transitions.append(f"{self.state}->{new}")
        log.info("breaker %s: %s -> %s", self.name, self.state, new)
        self.state = new

    def retry_after(self) -> float:
        if self.state == "open":
            return max(0.0, self.cooldown_s - (self.clock() - self.opened_at))
        return 1.0                                        # half-open, probe busy

    def before_call(self) -> None:
        """Raise CircuitOpen if this provider must not be called now."""
        if self.state == "open":
            if self.clock() - self.opened_at < self.cooldown_s:
                raise CircuitOpen(self.name, self.retry_after())
            self._move("half_open")                       # lazy: checked only when someone asks
        if self.state == "half_open":
            if self.probe_in_flight:
                raise CircuitOpen(self.name, self.retry_after())
            self.probe_in_flight = True                   # this caller is the probe

    def record_success(self) -> None:
        if self.state == "half_open":
            self.probe_in_flight = False
            self.results.clear()
            self._move("closed")
        else:
            self.results.append(True)

    def record_failure(self) -> None:
        if self.state == "half_open":
            self._open()
            return
        self.results.append(False)
        n = len(self.results)
        if n >= self.min_calls and self.results.count(False) / n >= self.threshold:
            self._open()

    def record_ignored(self) -> None:
        """Outcome says nothing about health (429, 400, cancelled). Only frees the probe slot."""
        self.probe_in_flight = False

    def _open(self) -> None:
        self.opened_at = self.clock()
        self.probe_in_flight = False
        self.results.clear()
        self._move("open")
