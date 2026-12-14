# dist-bulkhead-pool

Concurrency bulkhead isolator capping in-flight calls and queue depth per downstream service, with rejection metrics. Written in Python for distributed systems, queues, and resilience, it runs locally and its test suite is fully testable offline.

## Problem

One slow downstream must not exhaust the whole thread pool. Bulkheads partition capacity per dependency: when a downstream saturates, new calls fail fast instead of queueing unboundedly.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Demo saturation at 2 concurrent:

```bash
dist-bulkhead-pool --downstream payments --max-concurrent 2 --attempts 5 --json
```

3. Python API with a context manager:

```bash
python3 -c "from dist_bulkhead_pool import BulkheadPool; p=BulkheadPool(2); print(p.try_acquire('db'))"
```

## Architecture

`try_acquire` is non-blocking: under capacity it grants a slot, at capacity (and queue depth) it raises `BulkheadFull` immediately. Per-downstream stats track acquired/rejected/released/peak concurrency. Thread-safe via a single lock.

## Usage

```python
from dist_bulkhead_pool import BulkheadPool

pool = BulkheadPool(max_concurrent=10)
with pool.slot("payments"):
    call_payments()
```

CLI flags: `--downstream`, `--max-concurrent`, `--attempts`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
