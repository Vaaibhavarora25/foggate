"""50-thread concurrency race benchmark proving fenced CAT transition & idempotent watch locks."""

from __future__ import annotations

import statistics
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from foggate.feeds import build_historical_replay_snapshot
from foggate.store import DuplicateWatchError, LocalFogStore, TransitionConflictError


def run_benchmark(workers: int = 50) -> dict[str, int | float]:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "foggate_bench.sqlite")
        store = LocalFogStore(db_path)
        snap = build_historical_replay_snapshot("VIDP")
        store.record_snapshot(snap)  # Sets state_epoch = 1

        barrier = threading.Barrier(workers)
        lock_outcomes: list[str] = []
        watch_outcomes: list[str] = []
        latencies_ms: list[float] = []
        mtx = threading.Lock()

        def worker(idx: int) -> None:
            barrier.wait()
            t0 = time.perf_counter()
            try:
                store.claim_transition_lock("VIDP", expected_epoch=1)
                lo = "winner"
            except TransitionConflictError:
                lo = "fenced"

            try:
                store.create_watch("VIDP", "6E-204", "CAT3B_JET", "bench@example.com", "bench-shared-idem")
                wo = "winner"
            except DuplicateWatchError:
                wo = "duplicate"

            dt = (time.perf_counter() - t0) * 1000.0
            with mtx:
                lock_outcomes.append(lo)
                watch_outcomes.append(wo)
                latencies_ms.append(dt)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(worker, range(workers)))

        store.close()
        assert lock_outcomes.count("winner") == 1
        assert lock_outcomes.count("fenced") == workers - 1
        assert watch_outcomes.count("winner") == 1
        assert watch_outcomes.count("duplicate") == workers - 1

        return {
            "workers": workers,
            "transition_winners": lock_outcomes.count("winner"),
            "transition_fenced": lock_outcomes.count("fenced"),
            "watch_winners": watch_outcomes.count("winner"),
            "watch_duplicates_blocked": watch_outcomes.count("duplicate"),
            "p50_ms": round(statistics.median(latencies_ms), 2),
            "p95_ms": round(sorted(latencies_ms)[max(0, int(0.95 * len(latencies_ms)) - 1)], 2),
        }


if __name__ == "__main__":
    print("Benchmark passed:", run_benchmark(50))
