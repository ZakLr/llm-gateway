"""Per-provider circuit breaker: closed -> open after N failures -> half-open probe."""

from __future__ import annotations

from collections.abc import Callable

CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half_open"
STATE_VALUE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}


class CircuitBreaker:
    def __init__(self, failure_threshold: int, reset_s: float, clock: Callable[[], float]) -> None:
        self._threshold = failure_threshold
        self._reset_s = reset_s
        self._clock = clock
        self.state = CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False

    def allow(self) -> bool:
        """Call right before an attempt. In half-open only one probe is let through."""
        if self.state == OPEN:
            if self._clock() - self._opened_at < self._reset_s:
                return False
            self.state = HALF_OPEN
            self._probe_in_flight = False
        if self.state == HALF_OPEN:
            if self._probe_in_flight:
                return False
            self._probe_in_flight = True
        return True

    def record_success(self) -> None:
        self.state = CLOSED
        self._failures = 0
        self._probe_in_flight = False

    def record_failure(self) -> None:
        if self.state == HALF_OPEN or self._failures + 1 >= self._threshold:
            self._trip()
        else:
            self._failures += 1

    def release_probe(self) -> None:
        """The attempt was cancelled, so it says nothing about the provider's health."""
        self._probe_in_flight = False

    def _trip(self) -> None:
        self.state = OPEN
        self._opened_at = self._clock()
        self._failures = 0
        self._probe_in_flight = False
