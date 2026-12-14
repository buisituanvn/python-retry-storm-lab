"""Reproducible benchmark comparing three Python retry strategies under brownout.

Run directly:
    python src/benchmark.py
"""

from __future__ import annotations

import asyncio
import json
import platform
import sys
import time
from dataclasses import asdict, dataclass

from fault_simulator import DegradedBackend
from retry_guard import (
    CircuitBreaker,
    CircuitOpenError,
    ResilientClient,
    RetryBudget,
    RetryBudgetExceededError,
    RetryExhaustedError,
    RetryPolicy,
)


@dataclass
class ScenarioResult:
    strategy: str
    initial_requests: int
    downstream_hits: int
    amplification_ratio: float
    peak_in_flight: int
    overload_sheds: int
    success_rate_pct: float
    short_circuited: int
    budget_rejected: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    wall_time_ms: float


async def run_scenario(strategy: str, total_requests: int = 180) -> ScenarioResult:
    backend = DegradedBackend(
        capacity_limit=12,
        brownout_start_s=0.06,
        brownout_end_s=0.22,
        base_latency_s=0.006,
        seed=2026,
    )

    if strategy == "naive_fixed_retry":
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=5, base_delay_s=0.015, max_delay_s=0.015, jitter="none"),
            budget=None,
            breaker=None,
            seed=42,
        )
    elif strategy == "exp_full_jitter":
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=5, base_delay_s=0.015, max_delay_s=0.16, jitter="full"),
            budget=None,
            breaker=None,
            seed=42,
        )
    elif strategy == "guarded_budget_breaker":
        client = ResilientClient(
            policy=RetryPolicy(max_attempts=4, base_delay_s=0.015, max_delay_s=0.16, jitter="full"),
            budget=RetryBudget(window_s=2.0, max_retry_ratio=0.20, min_retries_per_window=4),
            breaker=CircuitBreaker(failure_threshold=6, recovery_timeout_s=0.12, half_open_max_probes=2),
            seed=42,
        )
    else:
        raise ValueError(f"Unknown strategy: {strategy}")

    backend.reset_clock()
    started = time.monotonic()
    tasks = []

    async def invoke(req_id: int) -> None:
        try:
            await client.execute(lambda: backend.handle(req_id))
        except (RetryExhaustedError, CircuitOpenError, RetryBudgetExceededError):
            pass

    # Dispatch requests in steady waves across pre-brownout, brownout, and recovery
    wave_size = 10
    for idx in range(total_requests):
        tasks.append(asyncio.create_task(invoke(idx)))
        if (idx + 1) % wave_size == 0:
            await asyncio.sleep(0.024)

    await asyncio.gather(*tasks)
    wall_ms = (time.monotonic() - started) * 1000.0
    m = client.metrics

    return ScenarioResult(
        strategy=strategy,
        initial_requests=m.initial_requests,
        downstream_hits=backend.stats.total_hits,
        amplification_ratio=round(m.amplification_ratio, 2),
        peak_in_flight=backend.stats.peak_in_flight,
        overload_sheds=backend.stats.overload_sheds,
        success_rate_pct=round(m.success_rate_pct, 1),
        short_circuited=m.short_circuited,
        budget_rejected=m.budget_rejected,
        p50_ms=round(m.percentile_ms(50), 1),
        p95_ms=round(m.percentile_ms(95), 1),
        p99_ms=round(m.percentile_ms(99), 1),
        wall_time_ms=round(wall_ms, 1),
    )


async def main() -> None:
    strategies = [
        "naive_fixed_retry",
        "exp_full_jitter",
        "guarded_budget_breaker",
    ]
    results = [await run_scenario(s) for s in strategies]

    payload = {
        "environment": {
            "python": sys.version.split()[0],
            "os": f"{platform.system()} {platform.release()}",
            "total_requests_per_scenario": 180,
            "brownout_window_ms": "60-220ms",
            "backend_capacity_limit": 12,
        },
        "results": [asdict(r) for r in results],
    }
    print(json.dumps(payload, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
