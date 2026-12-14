# Python Retry Storm Lab & Cooperative Event-Loop Benchmark

Reproducible code, unit tests, and benchmark harness backing two technical writing articles:

1. **Python Asyncio Retry Storm Defenses** (`src/retry_guard.py`, `src/fault_simulator.py`, `src/benchmark.py`): compares naive fixed retries, exponential backoff with full jitter, and a guarded client combining full jitter, a sliding-window retry budget, and a three-state circuit breaker.
2. **Cooperative Event-Loop Task Chunking** (`src/event_loop_chunker.mjs`): measures main-thread/event-loop blocking lag for synchronous vs. 8ms frame-budget yielded processing in Node.js 24+.

## Requirements

- **Python 3.11+** (tested on Python 3.13.13, standard library only — zero third-party packages required)
- **Node.js 20+** (tested on Node.js v24.18.1, built-in `node:test` runner — zero `npm` dependencies required)

## Quick Start

### Run Python unit tests & retry-storm benchmark

```bash
python -m unittest discover -s tests -v
python src/benchmark.py
```

### Run Node.js unit tests & event-loop chunking benchmark

```bash
node --test tests/test_event_loop_chunker.mjs
node src/event_loop_chunker.mjs
```

## Measured Reference Output

### Retry-Storm Benchmark (`python src/benchmark.py`, 180 requests, capacity limit 12, 60–220ms brownout)

| Strategy | Downstream Hits | Amplification | Peak In-Flight | Overload Sheds | Success Rate | p95 Latency | Wall Time |
|---|---:|---:|---:|---:|---:|---:|---:|
| `naive_fixed_retry` | 759 | 4.22x | 155 | 601 | 29.4% | 2196.7 ms | 2724.0 ms |
| `exp_full_jitter` | 756 | 4.20x | 157 | 601 | 29.4% | 2227.6 ms | 2722.4 ms |
| `guarded_budget_breaker` | 84 | 0.47x | 10 | 0 | 40.0% | 30.5 ms | 561.7 ms |

### Cooperative Event-Loop Chunking (`node src/event_loop_chunker.mjs`, 120,000 items, 8ms budget)

| Mode | Total Time | Max Event-Loop Lag | Yields | Checksum Match |
|---|---:|---:|---:|---|
| Synchronous | 96.1 ms | 91.4 ms | 0 | `4182356224` |
| Chunked (8ms) | 101.0 ms | 12.4 ms | 12 | `4182356224` |
