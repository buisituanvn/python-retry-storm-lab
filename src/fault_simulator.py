"""Deterministic downstream overload simulator for retry storm benchmarks.

Models a realistic service with:
- A hard brownout window (simulating a database failover or deploy hiccup)
- Soft overload collapse: once in-flight concurrency exceeds `capacity_limit`,
  queuing delay grows and shed probability climbs sharply, reproducing real
  metastable retry-storm lockup when naive clients hammer a recovering service.
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass

from retry_guard import TransientServiceError


@dataclass
class BackendStats:
    total_hits: int = 0
    peak_in_flight: int = 0
    overload_sheds: int = 0
    brownout_errors: int = 0
    served_ok: int = 0


class DegradedBackend:
    def __init__(
        self,
        capacity_limit: int = 12,
        brownout_start_s: float = 0.08,
        brownout_end_s: float = 0.24,
        base_latency_s: float = 0.008,
        seed: int = 1337,
    ) -> None:
        self.capacity_limit = capacity_limit
        self.brownout_start_s = brownout_start_s
        self.brownout_end_s = brownout_end_s
        self.base_latency_s = base_latency_s
        self._rng = random.Random(seed)
        self._start_t = time.monotonic()
        self._in_flight = 0
        self.stats = BackendStats()

    def reset_clock(self) -> None:
        self._start_t = time.monotonic()

    async def handle(self, request_id: int) -> str:
        elapsed = time.monotonic() - self._start_t
        self._in_flight += 1
        self.stats.total_hits += 1
        if self._in_flight > self.stats.peak_in_flight:
            self.stats.peak_in_flight = self._in_flight

        try:
            in_brownout = self.brownout_start_s <= elapsed <= self.brownout_end_s
            overloaded = self._in_flight > self.capacity_limit

            # Queuing penalty escalates quadratically once above capacity
            overload_excess = max(0, self._in_flight - self.capacity_limit)
            simulated_delay = self.base_latency_s + (0.004 * overload_excess)
            if in_brownout:
                simulated_delay += 0.015

            await asyncio.sleep(simulated_delay)

            if in_brownout:
                self.stats.brownout_errors += 1
                raise TransientServiceError(f"503 brownout on request {request_id}")

            if overloaded:
                shed_prob = min(0.95, 0.25 + 0.10 * overload_excess)
                if self._rng.random() < shed_prob:
                    self.stats.overload_sheds += 1
                    raise TransientServiceError(
                        f"503 overload shed (in_flight={self._in_flight}) on request {request_id}"
                    )

            self.stats.served_ok += 1
            return f"ok:{request_id}"
        finally:
            self._in_flight -= 1
