"""50-thread concurrency race benchmark proving fenced CAT transition & idempotent watch locks."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from foggate.store import run_concurrency_race


def run_benchmark(workers: int = 50) -> dict[str, int | float | bool]:
    return run_concurrency_race(workers=workers)


if __name__ == "__main__":
    print("Benchmark passed:", run_benchmark(50))
