"""Production-oriented retry storm defenses for Python asyncio clients.

Implements three composable layers using only the Python standard library:
1. Backoff with configurable jitter (none, full, equal)
2. Sliding-window RetryBudget (caps retry amplification under sustained outage)
3. Three-state CircuitBreaker (CLOSED -> OPEN -> HALF_OPEN fail-fast protection)
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
import math
import random
import time
from typing import Awaitable, Callable, Deque, List, Optional, TypeVar

T = TypeVar("T")


class RetryExhaustedError(RuntimeError):
    """Raised when all allowed retry attempts fail."""


class CircuitOpenError(RuntimeError):
    """Raised when the circuit breaker short-circuits a call."""


class RetryBudgetExceededError(RuntimeError):
    """Raised when retrying would exceed the allowed retry-to-request budget."""


class TransientServiceError(RuntimeError):
    """Represents a retryable downstream failure (e.g. HTTP 503 / 429 / timeout)."""


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 4
    base_delay_s: float = 0.02
    max_delay_s: float = 0.25
    jitter: str = "full"  # "none" | "full" | "equal"

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if not math.isfinite(self.base_delay_s) or not math.isfinite(self.max_delay_s):
            raise ValueError("delays must be finite numbers")
        if self.base_delay_s < 0 or self.max_delay_s < 0:
            raise ValueError("delays must be non-negative")
        if self.max_delay_s < self.base_delay_s:
            raise ValueError("max_delay_s must be >= base_delay_s")
        if self.jitter not in {"none", "full", "equal"}:
            raise ValueError(f"Unsupported jitter mode: {self.jitter}")

    def compute_delay(self, attempt_index: int, rng: random.Random) -> float:
        """Compute backoff delay before retry number `attempt_index` (1-based)."""
        if attempt_index < 1:
            raise ValueError("attempt_index must be >= 1")
        exp_delay = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt_index - 1)))
        if self.jitter == "none":
            return exp_delay
        if self.jitter == "full":
            return rng.uniform(0.0, exp_delay)
        # equal jitter: half deterministic, half randomized
        half = exp_delay / 2.0
        return half + rng.uniform(0.0, half)


class RetryBudget:
    """Sliding-window token budget that bounds retries relative to initial calls.

    Inspired by Envoy/Finagle retry budgets: allows up to `max_retry_ratio` of
    recent initial requests plus `min_retries_per_window` so low-traffic
    services still recover from isolated blips without permitting retry storms.
    """

    def __init__(
        self,
        window_s: float = 10.0,
        max_retry_ratio: float = 0.20,
        min_retries_per_window: int = 3,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if window_s <= 0:
            raise ValueError("window_s must be > 0")
        if not 0.0 <= max_retry_ratio <= 1.0:
            raise ValueError("max_retry_ratio must be in [0.0, 1.0]")
        if min_retries_per_window < 0:
            raise ValueError("min_retries_per_window must be >= 0")
        self.window_s = window_s
        self.max_retry_ratio = max_retry_ratio
        self.min_retries_per_window = min_retries_per_window
        self._clock = clock
        self._requests: Deque[float] = deque()
        self._retries: Deque[float] = deque()

    def _evict_expired(self, now: float) -> None:
        cutoff = now - self.window_s
        while self._requests and self._requests[0] < cutoff:
            self._requests.popleft()
        while self._retries and self._retries[0] < cutoff:
            self._retries.popleft()

    def record_initial_request(self) -> None:
        now = self._clock()
        self._evict_expired(now)
        self._requests.append(now)

    def try_acquire_retry(self) -> bool:
        now = self._clock()
        self._evict_expired(now)
        ratio_cap = int(math.floor(len(self._requests) * self.max_retry_ratio))
        allowed = max(self.min_retries_per_window, ratio_cap)
        if len(self._retries) >= allowed:
            return False
        self._retries.append(now)
        return True

    def snapshot(self) -> dict[str, int]:
        now = self._clock()
        self._evict_expired(now)
        return {
            "window_requests": len(self._requests),
            "window_retries": len(self._retries),
        }


class CircuitBreaker:
    """Three-state circuit breaker with bounded HALF_OPEN probing."""

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout_s: float = 0.15,
        half_open_max_probes: int = 2,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout_s <= 0:
            raise ValueError("recovery_timeout_s must be > 0")
        if half_open_max_probes < 1:
            raise ValueError("half_open_max_probes must be >= 1")
        self.failure_threshold = failure_threshold
        self.recovery_timeout_s = recovery_timeout_s
        self.half_open_max_probes = half_open_max_probes
        self._clock = clock

        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: Optional[float] = None
        self._half_open_in_flight = 0
        self._half_open_successes = 0

    @property
    def state(self) -> CircuitState:
        self._maybe_transition_to_half_open()
        return self._state

    def _maybe_transition_to_half_open(self) -> None:
        if self._state == CircuitState.OPEN and self._opened_at is not None:
            if (self._clock() - self._opened_at) >= self.recovery_timeout_s:
                self._state = CircuitState.HALF_OPEN
                self._half_open_in_flight = 0
                self._half_open_successes = 0

    def allow_request(self) -> bool:
        self._maybe_transition_to_half_open()
        if self._state == CircuitState.CLOSED:
            return True
        if self._state == CircuitState.OPEN:
            return False
        # HALF_OPEN: admit only bounded concurrent probes
        if self._half_open_in_flight < self.half_open_max_probes:
            self._half_open_in_flight += 1
            return True
        return False

    def release_half_open_probe(self) -> None:
        """Release a HALF_OPEN probe slot without recording a service failure.

        Used when a probe terminates with a non-transient client error (e.g. HTTP 400)
        or task cancellation (`asyncio.CancelledError`), preventing permanent deadlock
        of `_half_open_in_flight`.
        """
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_in_flight = max(0, self._half_open_in_flight - 1)

    def record_success(self) -> None:
        if self._state == CircuitState.OPEN:
            # Ignore stale completions from requests started before tripping OPEN
            return
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
            self._half_open_successes += 1
            if self._half_open_successes >= self.half_open_max_probes:
                self._state = CircuitState.CLOSED
                self._consecutive_failures = 0
                self._opened_at = None
        else:
            self._consecutive_failures = 0

    def record_failure(self) -> None:
        if self._state == CircuitState.OPEN:
            # Already OPEN; do not extend `_opened_at` from stale in-flight failures
            return
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()
            self._half_open_successes = 0
            return

        self._consecutive_failures += 1
        if self._consecutive_failures >= self.failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()


@dataclass
class ClientMetrics:
    initial_requests: int = 0
    downstream_attempts: int = 0
    retry_attempts: int = 0
    successes: int = 0
    failures: int = 0
    short_circuited: int = 0
    budget_rejected: int = 0
    latencies_ms: List[float] = field(default_factory=list)

    @property
    def amplification_ratio(self) -> float:
        if self.initial_requests == 0:
            return 0.0
        return self.downstream_attempts / self.initial_requests

    @property
    def success_rate_pct(self) -> float:
        if self.initial_requests == 0:
            return 0.0
        return (self.successes / self.initial_requests) * 100.0

    def percentile_ms(self, p: float) -> float:
        if not self.latencies_ms:
            return 0.0
        ordered = sorted(self.latencies_ms)
        idx = min(len(ordered) - 1, max(0, int(math.ceil((p / 100.0) * len(ordered))) - 1))
        return ordered[idx]


class ResilientClient:
    """Async execution wrapper combining backoff, retry budget, and circuit breaker."""

    def __init__(
        self,
        policy: RetryPolicy,
        budget: Optional[RetryBudget] = None,
        breaker: Optional[CircuitBreaker] = None,
        seed: int = 42,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.policy = policy
        self.budget = budget
        self.breaker = breaker
        self._rng = random.Random(seed)
        self._sleep = sleep_fn
        self._clock = clock
        self.metrics = ClientMetrics()

    async def execute(self, operation: Callable[[], Awaitable[T]]) -> T:
        started = self._clock()
        self.metrics.initial_requests += 1
        if self.budget is not None:
            self.budget.record_initial_request()

        last_exc: Optional[Exception] = None

        for attempt in range(1, self.policy.max_attempts + 1):
            if self.breaker is not None and not self.breaker.allow_request():
                self.metrics.short_circuited += 1
                self.metrics.failures += 1
                self.metrics.latencies_ms.append((self._clock() - started) * 1000.0)
                raise CircuitOpenError("Circuit breaker is OPEN; failing fast.")

            if attempt > 1:
                self.metrics.retry_attempts += 1

            self.metrics.downstream_attempts += 1
            try:
                result = await operation()
            except TransientServiceError as exc:
                last_exc = exc
                if self.breaker is not None:
                    self.breaker.record_failure()

                if attempt >= self.policy.max_attempts:
                    break

                if self.budget is not None and not self.budget.try_acquire_retry():
                    self.metrics.budget_rejected += 1
                    self.metrics.failures += 1
                    self.metrics.latencies_ms.append((self._clock() - started) * 1000.0)
                    raise RetryBudgetExceededError("Retry budget exhausted; aborting retry.") from exc

                delay_s = self.policy.compute_delay(attempt, self._rng)
                if delay_s > 0:
                    await self._sleep(delay_s)
            except BaseException:
                # Release HALF_OPEN probe slot on non-transient errors (e.g. HTTP 400)
                # or task cancellation without tripping the breaker.
                if self.breaker is not None:
                    self.breaker.release_half_open_probe()
                self.metrics.failures += 1
                self.metrics.latencies_ms.append((self._clock() - started) * 1000.0)
                raise
            else:
                if self.breaker is not None:
                    self.breaker.record_success()
                self.metrics.successes += 1
                self.metrics.latencies_ms.append((self._clock() - started) * 1000.0)
                return result

        self.metrics.failures += 1
        self.metrics.latencies_ms.append((self._clock() - started) * 1000.0)
        raise RetryExhaustedError(
            f"Operation failed after {self.policy.max_attempts} attempts"
        ) from last_exc
