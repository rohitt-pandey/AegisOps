"""Circuit breaker protecting downstream catalog/order dependencies."""

from __future__ import annotations

import threading
import time
from enum import Enum


class BreakerState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    """Thread-safe circuit breaker with CLOSED -> OPEN -> HALF_OPEN transitions."""

    def __init__(self, failure_threshold: int = 3, recovery_seconds: float = 30.0) -> None:
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self._lock = threading.Lock()
        self._state = BreakerState.CLOSED
        self._failure_count = 0
        self._opened_at: float | None = None
        self._custom_ttl: float | None = None

    @property
    def state(self) -> BreakerState:
        with self._lock:
            self._maybe_transition_to_half_open()
            return self._state

    def _maybe_transition_to_half_open(self) -> None:
        if self._state == BreakerState.OPEN and self._opened_at is not None:
            ttl = self._custom_ttl if self._custom_ttl is not None else self.recovery_seconds
            if (time.monotonic() - self._opened_at) >= ttl:
                self._state = BreakerState.HALF_OPEN

    def allow_request(self) -> bool:
        with self._lock:
            self._maybe_transition_to_half_open()
            return self._state in (BreakerState.CLOSED, BreakerState.HALF_OPEN)

    def record_success(self) -> None:
        with self._lock:
            self._failure_count = 0
            self._opened_at = None
            self._custom_ttl = None
            self._state = BreakerState.CLOSED

    def record_failure(self) -> None:
        with self._lock:
            self._failure_count += 1
            if self._failure_count >= self.failure_threshold or self._state == BreakerState.HALF_OPEN:
                self._state = BreakerState.OPEN
                self._opened_at = time.monotonic()

    def force_open(self, ttl_seconds: float | None = None) -> None:
        """Explicitly trip the circuit breaker (e.g., by an autonomous remediation agent)."""
        with self._lock:
            self._state = BreakerState.OPEN
            self._opened_at = time.monotonic()
            self._custom_ttl = ttl_seconds

    def reset(self) -> None:
        with self._lock:
            self._state = BreakerState.CLOSED
            self._failure_count = 0
            self._opened_at = None
            self._custom_ttl = None

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            self._maybe_transition_to_half_open()
            return {
                "state": self._state.value,
                "failure_count": self._failure_count,
                "failure_threshold": self.failure_threshold,
            }
