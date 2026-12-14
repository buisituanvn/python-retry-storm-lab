---
title: "Why Exponential Backoff Still Causes Retry Storms in Python asyncio (And How Retry Budgets + Circuit Breakers Stop Them)"
tags: [python, asyncio, reliability, backend, observability]
---

# Why Exponential Backoff Still Causes Retry Storms in Python `asyncio` (And How Retry Budgets + Circuit Breakers Stop Them)

A 160-millisecond database failover should cause a brief blip, not a four-minute outage. Yet in `asyncio` services that retry HTTP 503 responses five times, the failover ends and the service stays down anyway. Traffic has not doubled; your own clients have multiplied it by four.

Most teams respond to their first retry storm by adding exponential backoff and full jitter. That fixes synchronized thundering herds, not sustained overload. Once in-flight concurrency crosses a downstream service's saturation knee, randomized retries still keep the queue pinned above capacity long after the original fault clears.

This post walks through a reproducible Python 3.13 `asyncio` harness comparing three client strategies against an identical brownout and overload curve, explains why full jitter alone failed under test, and shows how pairing a sliding-window `RetryBudget` with a three-state `CircuitBreaker` cut downstream traffic from 759 hits to 84 and dropped p95 latency from 2,196.7 ms to 30.5 ms.

## The Failure Mode: Metastable Overload After a Brief Brownout

When a downstream service operates near capacity (`capacity_limit = 12` concurrent requests in our simulator), queuing delay and load shedding rise sharply above that threshold. During a 160ms brownout (`60ms` to `220ms`), requests fail with `TransientServiceError` (modeling HTTP 503 or timeout).

If 180 incoming requests each retry up to 5 times, failed calls stay resident in memory while new user waves keep arriving. By the time the brownout ends at `220ms`, in-flight concurrency has already ballooned past `150`. The recovering backend spends all its capacity shedding overload rather than completing fresh traffic.

In `src/fault_simulator.py`, `DegradedBackend.handle` models this exact feedback loop:

```python
overload_excess = max(0, self._in_flight - self.capacity_limit)
simulated_delay = self.base_latency_s + (0.004 * overload_excess)
if in_brownout:
    simulated_delay += 0.015
```

Because delay grows with `overload_excess` and requests above `capacity_limit` shed probabilistically, a client that refuses to back off globally keeps the backend trapped in overload after the brownout window closes.

## Layer 1: Full Jitter Spreads Spikes, Not Aggregate Load

In `src/retry_guard.py`, `RetryPolicy.compute_delay` implements three backoff modes: deterministic (`none`), `equal`, and `full` jitter:

```python
def compute_delay(self, attempt_index: int, rng: random.Random) -> float:
    if attempt_index < 1:
        raise ValueError("attempt_index must be >= 1")
    exp_delay = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt_index - 1)))
    if self.jitter == "none":
        return exp_delay
    if self.jitter == "full":
        return rng.uniform(0.0, exp_delay)
    half = exp_delay / 2.0
    return half + rng.uniform(0.0, half)
```

Full jitter prevents 10 callers from waking up on the exact same millisecond. That helps when a brief single-node blip affects a small fraction of traffic. Under a full brownout, however, spreading 576 retries across a wider interval still feeds 4.2x normal load into a backend whose capacity is 12 concurrent calls.

## Layer 2: Bounding Amplification with a Sliding-Window `RetryBudget`

Per-request retry caps (`max_attempts = 4`) fail at the fleet level because every failing request independently assumes it is an exception. A `RetryBudget` (the same idea Envoy and Finagle ship in production proxies) enforces a process-wide ratio: retries inside a sliding window cannot exceed `max_retry_ratio` (here `0.20`, or 20%) of recent initial requests, with a small floor (`min_retries_per_window`) so low-QPS services still recover from isolated errors.

```python
class RetryBudget:
    def try_acquire_retry(self) -> bool:
        now = self._clock()
        self._evict_expired(now)
        ratio_cap = int(math.floor(len(self._requests) * self.max_retry_ratio))
        allowed = max(self.min_retries_per_window, ratio_cap)
        if len(self._retries) >= allowed:
            return False
        self._retries.append(now)
        return True
```

Two design choices matter here:

1. **Monotonic clock injection (`clock=time.monotonic`)**: wall clocks jump on NTP sync and break window eviction; injecting the clock also lets unit tests advance time deterministically without `sleep()`.
2. **Fail fast on budget exhaustion**: when `try_acquire_retry()` returns `False`, `ResilientClient.execute` raises `RetryBudgetExceededError` immediately instead of queuing another attempt. That preserves worker slots and avoids starving healthy endpoints.

## Layer 3: Failing Fast and Probing Safely with `CircuitBreaker`

Even with retries capped at 20%, sending 100% of initial requests into a hard outage wastes sockets and queues latency. `CircuitBreaker` tracks consecutive transient failures and transitions across three states:

- **`CLOSED`**: traffic flows normally; any success resets the consecutive failure counter.
- **`OPEN`**: tripped once `_consecutive_failures >= failure_threshold`. Calls fail immediately with `CircuitOpenError` until `recovery_timeout_s` elapses.
- **`HALF_OPEN`**: admits at most `half_open_max_probes` concurrent probes (here `2`). If all probes succeed, the breaker closes; if a single probe fails, it re-opens immediately and restarts the recovery timer.

Limiting concurrent probes in `HALF_OPEN` is a common omission in naive circuit breaker snippets. Without `_half_open_in_flight < self.half_open_max_probes`, 50 waiting coroutines can all rush through the instant `recovery_timeout_s` expires and knock the recovering service back offline.

## Measured Results (Python 3.13.13 on Windows 11)

Running `python src/benchmark.py` dispatches 180 requests in 10-request waves across the pre-brownout, 60–220ms brownout, and recovery phases against `DegradedBackend(capacity_limit=12, seed=2026)`:

| Strategy | Initial Req | Downstream Hits | Amplification | Peak In-Flight | Overload Sheds | Success Rate | Short-Circuited | Budget Rejected | p50 (ms) | p95 (ms) | p99 (ms) | Wall Time (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `naive_fixed_retry` | 180 | 759 | 4.22x | 155 | 601 | 29.4% | 0 | 0 | 2025.5 | 2196.7 | 2227.1 | 2724.0 |
| `exp_full_jitter` | 180 | 756 | 4.20x | 157 | 601 | 29.4% | 0 | 0 | 2050.2 | 2227.6 | 2257.1 | 2722.4 |
| `guarded_budget_breaker` | 180 | 84 | 0.47x | 10 | 0 | 40.0% | 104 | 4 | 0.0 | 30.5 | 47.6 | 561.7 |

Three observations stand out directly from the numbers:

1. **Full jitter barely moved the needle under sustained brownout.** `exp_full_jitter` hit the backend 756 times versus 759 for `naive_fixed_retry`, peaked at 157 in-flight calls (13x capacity), triggered 601 overload sheds, and stalled p95 latency at 2,227.6 ms.
2. **Budget + breaker kept peak concurrency below the saturation knee.** `guarded_budget_breaker` peaked at 10 in-flight requests (under the limit of 12), recorded **0 overload sheds**, and reduced total downstream calls by **88.9%** (759 down to 84).
3. **Failing fast increased completed work.** Because the client shed 104 calls during the brownout via `CircuitOpenError` and stopped 4 excess retries via `RetryBudgetExceededError`, the backend recovered cleanly the moment the brownout ended, lifting overall success rate from **29.4% to 40.0%** while cutting p95 latency by **98.6%** (2,196.7 ms to 30.5 ms).

*(Note: `p50 = 0.0 ms` in the guarded run reflects fast-path `CircuitOpenError` rejections completing in sub-millisecond time during the outage; in production, always track success-only latency separately from fast-fail error latency so alerts stay readable.)*

## Real Trade-Offs You Have to Manage

This pattern is not free:

- **Higher short-term error visibility during brief blips**: a strict `failure_threshold` will open the breaker and return `CircuitOpenError` to requests that might have succeeded 30ms later. Tune `failure_threshold` against your baseline traffic rate, not an arbitrary constant.
- **Process-local state across horizontal replicas**: an in-memory `RetryBudget` and `CircuitBreaker` only sees one Python worker process. With 40 Gunicorn/Uvicorn workers, each worker maintains its own probe window; `half_open_max_probes=2` per worker still means up to 80 probes fleet-wide unless you coordinate at a service mesh (Envoy) or adjust probe timeouts with jitter.
- **Idempotency is mandatory**: never wrap non-idempotent writes (`POST /charges`) in automatic retries without an idempotency key. Notice `ResilientClient.execute` only catches `TransientServiceError`; HTTP 400 (`ValueError` in `tests/test_retry_guard.py`) propagates immediately without retrying or tripping the breaker.

## When NOT to Use This Pattern

Skip client-side retry budgets and circuit breakers when:

- **Your traffic already sits behind Envoy, Istio, or Linkerd with configured retry budgets and outlier detection.** Layering application retries on top of mesh retries multiplies amplification (`3 app retries × 3 mesh retries = 9x` load). Pick one layer.
- **The workload is an asynchronous background queue (Celery, RQ, SQS) with dead-letter queues.** Queue workers handle backoff with visibility timeouts and DLQs; adding an aggressive in-process circuit breaker can prematurely fail jobs that should simply be re-enqueued later.
- **You only make low-volume calls (<1 request/minute) to an external vendor API.** A circuit breaker with a 5-failure threshold adds state complexity without meaningful load protection; bounded exponential backoff with jitter and an explicit timeout is simpler and easier to debug.

## Production Rollout Checklist

Before turning this on for a live Python service:

1. **Separate retryable from non-retryable exceptions** — retry 429/503/connect timeouts; never retry 400/401/403/404 or non-idempotent mutations without idempotency keys.
2. **Emit four metrics from `ClientMetrics`**: `downstream_attempts / initial_requests` (alert if > 1.25), `short_circuited`, `budget_rejected`, and **success-only** p95 latency.
3. **Run the fault simulator against your real timeout budget**: clone the repo, adjust `capacity_limit` and `brownout_end_s` in `src/benchmark.py` to match your downstream SLA, and run `python -m unittest discover -s tests -v` to confirm every breaker state transition before shipping.
