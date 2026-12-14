"""Unit and integration tests for retry_guard and fault_simulator."""

from __future__ import annotations

import asyncio
import random
import sys
import unittest
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from benchmark import run_scenario
from retry_guard import (
    CircuitBreaker,
    CircuitOpenError,
    CircuitState,
    ResilientClient,
    RetryBudget,
    RetryBudgetExceededError,
    RetryExhaustedError,
    RetryPolicy,
    TransientServiceError,
)


class FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class RetryPolicyTests(unittest.TestCase):
    def test_validation_rejects_invalid_inputs(self) -> None:
        with self.assertRaises(ValueError):
            RetryPolicy(max_attempts=0)
        with self.assertRaises(ValueError):
            RetryPolicy(base_delay_s=-0.1)
        with self.assertRaises(ValueError):
            RetryPolicy(base_delay_s=float("nan"))
        with self.assertRaises(ValueError):
            RetryPolicy(base_delay_s=0.5, max_delay_s=0.1)
        with self.assertRaises(ValueError):
            RetryPolicy(jitter="unknown")

    def test_delay_bounds_for_all_jitter_modes(self) -> None:
        rng = random.Random(7)
        none_p = RetryPolicy(base_delay_s=0.1, max_delay_s=0.3, jitter="none")
        self.assertAlmostEqual(none_p.compute_delay(1, rng), 0.1)
        self.assertAlmostEqual(none_p.compute_delay(2, rng), 0.2)
        self.assertAlmostEqual(none_p.compute_delay(3, rng), 0.3)

        full_p = RetryPolicy(base_delay_s=0.1, max_delay_s=0.3, jitter="full")
        for _ in range(50):
            d = full_p.compute_delay(2, rng)
            self.assertGreaterEqual(d, 0.0)
            self.assertLessEqual(d, 0.2)

        equal_p = RetryPolicy(base_delay_s=0.1, max_delay_s=0.3, jitter="equal")
        for _ in range(50):
            d = equal_p.compute_delay(2, rng)
            self.assertGreaterEqual(d, 0.1)
            self.assertLessEqual(d, 0.2)


class RetryBudgetTests(unittest.TestCase):
    def test_enforces_ratio_and_evicts_expired_window(self) -> None:
        clock = FakeClock()
        budget = RetryBudget(
            window_s=10.0, max_retry_ratio=0.20, min_retries_per_window=2, clock=clock
        )
        for _ in range(20):
            budget.record_initial_request()

        # 20 * 0.20 = 4 retries permitted
        for _ in range(4):
            self.assertTrue(budget.try_acquire_retry())
        self.assertFalse(budget.try_acquire_retry())

        # Advance past window; old retries expire and min_retries_per_window applies
        clock.advance(10.5)
        self.assertTrue(budget.try_acquire_retry())
        self.assertTrue(budget.try_acquire_retry())
        self.assertFalse(budget.try_acquire_retry())


class CircuitBreakerTests(unittest.TestCase):
    def test_state_transitions_closed_open_half_open_closed(self) -> None:
        clock = FakeClock()
        cb = CircuitBreaker(
            failure_threshold=3, recovery_timeout_s=5.0, half_open_max_probes=2, clock=clock
        )
        self.assertEqual(cb.state, CircuitState.CLOSED)

        for _ in range(3):
            self.assertTrue(cb.allow_request())
            cb.record_failure()

        self.assertEqual(cb.state, CircuitState.OPEN)
        self.assertFalse(cb.allow_request())

        clock.advance(5.0)
        self.assertEqual(cb.state, CircuitState.HALF_OPEN)
        self.assertTrue(cb.allow_request())
        self.assertTrue(cb.allow_request())
        # Third concurrent probe is blocked while two are in-flight
        self.assertFalse(cb.allow_request())

        cb.record_success()
        self.assertEqual(cb.state, CircuitState.HALF_OPEN)
        cb.record_success()
        self.assertEqual(cb.state, CircuitState.CLOSED)

    def test_half_open_failure_reopens_immediately(self) -> None:
        clock = FakeClock()
        cb = CircuitBreaker(
            failure_threshold=2, recovery_timeout_s=1.0, half_open_max_probes=2, clock=clock
        )
        cb.record_failure()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.OPEN)
        clock.advance(1.5)
        self.assertTrue(cb.allow_request())
        self.assertTrue(cb.allow_request())
        # First probe fails and reopens; stale second probe completing must not corrupt OPEN timer/state
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.OPEN)
        opened_at_after_reopen = cb._opened_at
        clock.advance(0.4)
        cb.record_failure()
        cb.record_success()
        self.assertEqual(cb.state, CircuitState.OPEN)
        self.assertEqual(cb._opened_at, opened_at_after_reopen)


class ResilientClientAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_succeeds_after_transient_failures(self) -> None:
        attempts = 0

        async def flaky() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise TransientServiceError("temporary 503")
            return "recovered"

        async def no_sleep(_: float) -> None:
            return None

        client = ResilientClient(
            policy=RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05),
            sleep_fn=no_sleep,
        )
        res = await client.execute(flaky)
        self.assertEqual(res, "recovered")
        self.assertEqual(client.metrics.downstream_attempts, 3)
        self.assertEqual(client.metrics.retry_attempts, 2)
        self.assertEqual(client.metrics.successes, 1)

    async def test_non_transient_error_not_retried(self) -> None:
        calls = 0

        async def bad_request() -> str:
            nonlocal calls
            calls += 1
            raise ValueError("HTTP 400 invalid payload")

        client = ResilientClient(policy=RetryPolicy(max_attempts=4))
        with self.assertRaises(ValueError):
            await client.execute(bad_request)
        self.assertEqual(calls, 1)
        self.assertEqual(client.metrics.failures, 1)
        self.assertEqual(len(client.metrics.latencies_ms), 1)

    async def test_half_open_non_transient_and_cancel_do_not_deadlock_breaker(self) -> None:
        clock = FakeClock()
        breaker = CircuitBreaker(
            failure_threshold=1, recovery_timeout_s=1.0, half_open_max_probes=1, clock=clock
        )
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=1), breaker=breaker, clock=clock
        )

        async def fail_503() -> str:
            raise TransientServiceError("503")

        async def fail_400() -> str:
            raise ValueError("400 bad request")

        async def cancel_op() -> str:
            raise asyncio.CancelledError()

        async def ok_op() -> str:
            return "healthy"

        with self.assertRaises(RetryExhaustedError):
            await client.execute(fail_503)
        self.assertEqual(breaker.state, CircuitState.OPEN)

        clock.advance(1.5)
        self.assertEqual(breaker.state, CircuitState.HALF_OPEN)

        # Non-transient error must release HALF_OPEN probe slot instead of deadlocking
        with self.assertRaises(ValueError):
            await client.execute(fail_400)
        self.assertEqual(breaker.state, CircuitState.HALF_OPEN)

        # Cancelled probe must also release HALF_OPEN probe slot
        with self.assertRaises(asyncio.CancelledError):
            await client.execute(cancel_op)
        self.assertEqual(breaker.state, CircuitState.HALF_OPEN)

        # Subsequent healthy probe is admitted and closes the breaker
        self.assertEqual(await client.execute(ok_op), "healthy")
        self.assertEqual(breaker.state, CircuitState.CLOSED)

    async def test_budget_stops_retry_storm(self) -> None:
        async def always_fail() -> str:
            raise TransientServiceError("down")

        async def no_sleep(_: float) -> None:
            return None

        budget = RetryBudget(window_s=10.0, max_retry_ratio=0.1, min_retries_per_window=1)
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=5),
            budget=budget,
            sleep_fn=no_sleep,
        )
        with self.assertRaises(RetryBudgetExceededError):
            await client.execute(always_fail)
        self.assertEqual(client.metrics.budget_rejected, 1)
        self.assertEqual(client.metrics.retry_attempts, 1)

    async def test_breaker_fails_fast_when_open(self) -> None:
        async def always_fail() -> str:
            raise TransientServiceError("down")

        async def no_sleep(_: float) -> None:
            return None

        breaker = CircuitBreaker(failure_threshold=2, recovery_timeout_s=30.0)
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=2),
            breaker=breaker,
            sleep_fn=no_sleep,
        )
        with self.assertRaises(RetryExhaustedError):
            await client.execute(always_fail)

        with self.assertRaises(CircuitOpenError):
            await client.execute(always_fail)
        self.assertEqual(client.metrics.short_circuited, 1)

    async def test_guarded_strategy_reduces_amplification_vs_naive(self) -> None:
        naive = await run_scenario("naive_fixed_retry", total_requests=90)
        guarded = await run_scenario("guarded_budget_breaker", total_requests=90)
        self.assertLess(guarded.amplification_ratio, naive.amplification_ratio)
        self.assertLess(guarded.downstream_hits, naive.downstream_hits)


if __name__ == "__main__":
    unittest.main()
