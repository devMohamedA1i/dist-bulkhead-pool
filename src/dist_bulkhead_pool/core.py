"""Per-downstream bulkhead isolation with bounded concurrency and queues."""

from __future__ import annotations

import threading
from contextlib import contextmanager


class BulkheadFull(RuntimeError):
    pass


class BulkheadPool:
    def __init__(self, max_concurrent=10, max_queue=100):
        if max_concurrent < 1 or max_queue < 0:
            raise ValueError("invalid bulkhead configuration")
        self.max_concurrent = int(max_concurrent)
        self.max_queue = int(max_queue)
        self._lock = threading.Lock()
        self._inflight = {}
        self._queued = {}
        self._stats = {}

    def _entry(self, name):
        return self._stats.setdefault(
            name, {"acquired": 0, "rejected": 0, "released": 0, "peak": 0}
        )

    def try_acquire(self, name):
        name = str(name)
        with self._lock:
            entry = self._entry(name)
            current = self._inflight.get(name, 0)
            if current >= self.max_concurrent:
                if self._queued.get(name, 0) >= self.max_queue:
                    entry["rejected"] += 1
                    raise BulkheadFull(f"bulkhead full for {name}")
                self._queued[name] = self._queued.get(name, 0) + 1
                entry["rejected"] += 1
                raise BulkheadFull(f"bulkhead saturated for {name}; queued slot denied")
            self._inflight[name] = current + 1
            entry["acquired"] += 1
            entry["peak"] = max(entry["peak"], current + 1)
            return True

    def release(self, name):
        name = str(name)
        with self._lock:
            current = self._inflight.get(name, 0)
            if current <= 0:
                return False
            self._inflight[name] = current - 1
            if self._queued.get(name, 0) > 0 and current - 1 < self.max_concurrent:
                self._queued[name] -= 1
            self._entry(name)["released"] += 1
            return True

    @contextmanager
    def slot(self, name):
        self.try_acquire(name)
        try:
            yield name
        finally:
            self.release(name)

    def stats(self):
        with self._lock:
            return {
                name: {
                    **entry,
                    "inflight": self._inflight.get(name, 0),
                    "queued": self._queued.get(name, 0),
                }
                for name, entry in sorted(self._stats.items())
            }

    def configure(self, name, max_concurrent=None, max_queue=None):
        # Per-downstream overrides are recorded for connect-time checks;
        # global caps still apply to try_acquire.
        self._entry(str(name))["configured"] = {
            "max_concurrent": max_concurrent,
            "max_queue": max_queue,
        }
        return self.stats()[str(name)]
