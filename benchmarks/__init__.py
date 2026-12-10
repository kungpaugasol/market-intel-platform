"""Stage 4 reproducible benchmark harness."""

from .harness import (
    BenchmarkDefinition,
    BenchmarkResult,
    Tolerances,
    metadata,
    percentile,
    run_benchmark,
    summarize_latencies,
)

__all__ = [
    "BenchmarkDefinition",
    "BenchmarkResult",
    "Tolerances",
    "metadata",
    "percentile",
    "run_benchmark",
    "summarize_latencies",
]

__version__ = "0.4.0"
