"""Reproducible benchmark primitives.

The harness keeps setup/compilation out of the timed region, disables the
cyclic GC while timing, reports nearest-rank p50/p95/p99, and measures Python
allocation memory in a separate pass (never during timing). Metadata captures
the runtime and hardware context required to interpret the numbers.
"""

from __future__ import annotations

import gc
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import resource
import subprocess
import sys
import time
import tracemalloc
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

__all__ = [
    "BenchmarkDefinition",
    "Tolerances",
    "fingerprint_bytes",
    "fingerprint_json",
    "metadata",
    "percentile",
    "run_benchmark",
    "summarize_latencies",
]

_PACKAGE_NAMES = (
    "market-intel-platform",
    "market-intel-contracts",
    "market-intel-codec",
    "market-intel-compute",
    "market-intel-ingestion",
    "market-intel-serving",
)
_ENV_KEYS = (
    "PYTHONHASHSEED",
    "PYTHONDONTWRITEBYTECODE",
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "UV_THREADPOOL_SIZE",
)


@dataclass(frozen=True)
class Tolerances:
    numeric_rtol: float = 1e-12
    numeric_atol: float = 1e-9
    timing_warn_cv: float = 0.10
    timing_warn_p99_over_p50: float = 10.0

    def as_dict(self) -> dict[str, float]:
        return {
            "numeric_rtol": self.numeric_rtol,
            "numeric_atol": self.numeric_atol,
            "timing_warn_cv": self.timing_warn_cv,
            "timing_warn_p99_over_p50": self.timing_warn_p99_over_p50,
        }


@dataclass(frozen=True)
class BenchmarkDefinition:
    name: str
    events: int
    make_run: Callable[[], Callable[[], Any]]
    verify: Callable[[Any], None] | None = None
    bytes_processed: int | None = None
    input_fingerprint: str = ""
    metrics: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class BenchmarkResult:
    name: str
    events: int
    iterations: int
    warmup: int
    latency_ms: dict[str, float]
    throughput_events_per_s: float
    throughput_mib_per_s: float | None
    memory: dict[str, int | float]
    correctness: dict[str, Any]
    input_fingerprint: str
    bytes_processed: int | None = None
    metrics: dict[str, float] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "events": self.events,
            "bytes_processed": self.bytes_processed,
            "iterations": self.iterations,
            "warmup": self.warmup,
            "latency_ms": self.latency_ms,
            "throughput_events_per_s": self.throughput_events_per_s,
            "throughput_mib_per_s": self.throughput_mib_per_s,
            "memory": self.memory,
            "correctness": self.correctness,
            "input_fingerprint": self.input_fingerprint,
            "metrics": self.metrics,
            "warnings": self.warnings,
        }


def percentile(sorted_values: list[float], quantile: float) -> float:
    """Nearest-rank percentile over an already-sorted, non-empty list."""
    if not sorted_values:
        raise ValueError("cannot take a percentile of an empty series")
    if not 0.0 < quantile <= 1.0:
        raise ValueError("quantile must be in (0, 1]")
    rank = max(1, math.ceil(quantile * len(sorted_values)))
    return sorted_values[rank - 1]


def summarize_latencies(latencies_ns: list[int]) -> dict[str, float]:
    if not latencies_ns:
        raise ValueError("no latency samples")
    ordered = sorted(float(value) for value in latencies_ns)
    mean = sum(ordered) / len(ordered)
    variance = sum((value - mean) ** 2 for value in ordered) / len(ordered)
    stdev = math.sqrt(variance)
    return {
        "p50": percentile(ordered, 0.50) / 1_000_000,
        "p95": percentile(ordered, 0.95) / 1_000_000,
        "p99": percentile(ordered, 0.99) / 1_000_000,
        "mean": mean / 1_000_000,
        "min": ordered[0] / 1_000_000,
        "max": ordered[-1] / 1_000_000,
        "stdev": stdev / 1_000_000,
        "cv": (stdev / mean) if mean else 0.0,
    }


def fingerprint_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:32]


def fingerprint_json(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return fingerprint_bytes(encoded)


def _first_existing(paths: tuple[str, ...]) -> str | None:
    for path in paths:
        if Path(path).exists():
            return path
    return None


def _cpu_model() -> str:
    processor = platform.processor()
    if processor:
        return processor
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        for line in cpuinfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.machine()


def _total_memory_bytes() -> int | None:
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, OSError, ValueError):
        return None


def _process_maxrss_bytes() -> int | None:
    try:
        maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except (AttributeError, OSError):
        return None
    # Linux reports KiB; macOS reports bytes.
    return maxrss * 1024 if sys.platform.startswith("linux") else maxrss


def _cpu_governor() -> str | None:
    path = _first_existing(
        (
            "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor",
            "/sys/devices/system/cpu/cpufreq/policy0/scaling_governor",
        )
    )
    if path is None:
        return None
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _git_state() -> dict[str, Any]:
    state: dict[str, Any] = {"commit": None, "dirty": None}
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        if commit.returncode == 0:
            state["commit"] = commit.stdout.strip()
        status = subprocess.run(
            ["git", "status", "--porcelain"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        if status.returncode == 0:
            state["dirty"] = bool(status.stdout.strip())
    except (FileNotFoundError, subprocess.SubprocessError):
        pass
    return state


def metadata(*, label: str, notes: str, profile: str) -> dict[str, Any]:
    versions: dict[str, str | None] = {}
    for name in _PACKAGE_NAMES:
        try:
            versions[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name] = None
    try:
        go_version = subprocess.run(
            ["go", "version"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        go = go_version.stdout.strip() or None
    except (FileNotFoundError, subprocess.SubprocessError):
        go = None
    affinity = None
    if hasattr(os, "sched_getaffinity"):
        try:
            affinity = sorted(os.sched_getaffinity(0))
        except OSError:
            affinity = None
    return {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "label": label,
        "notes": notes,
        "profile": profile,
        "harness_version": 1,
        "runtime": {
            "python": sys.version,
            "python_implementation": platform.python_implementation(),
            "go": go,
            "packages": versions,
        },
        "hardware": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_model": _cpu_model(),
            "cpu_count": os.cpu_count(),
            "affinity_cpus": affinity,
            "total_memory_bytes": _total_memory_bytes(),
            "process_maxrss_bytes": _process_maxrss_bytes(),
            "cpu_governor": _cpu_governor(),
            "loadavg": list(os.getloadavg()) if hasattr(os, "getloadavg") else None,
        },
        "environment": {key: os.environ.get(key) for key in _ENV_KEYS},
        "git": _git_state(),
    }


def _measure_memory(make_run: Callable[[], Callable[[], Any]]) -> dict[str, int | float]:
    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    try:
        run = make_run()
        result = run()
        del result
        gc.collect()
        steady, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        result = run()
        del result
        gc.collect()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        if not was_tracing:
            tracemalloc.stop()
    return {
        "steady_bytes": steady,
        "peak_bytes": peak,
        "steady_mib": steady / (1024 * 1024),
        "peak_mib": peak / (1024 * 1024),
    }


def run_benchmark(
    definition: BenchmarkDefinition,
    *,
    iterations: int,
    warmup: int,
    tolerances: Tolerances,
) -> BenchmarkResult:
    if iterations < 1:
        raise ValueError("iterations must be >= 1")
    if warmup < 0:
        raise ValueError("warmup must be >= 0")

    run = definition.make_run()
    for _ in range(warmup):
        run()

    latencies: list[int] = []
    last_result: Any = None
    gc.collect()
    gc.disable()
    try:
        for _ in range(iterations):
            started = time.perf_counter_ns()
            last_result = run()
            latencies.append(time.perf_counter_ns() - started)
    finally:
        gc.enable()

    latency = summarize_latencies(latencies)
    total_seconds = sum(latencies) / 1_000_000_000
    throughput = (definition.events * iterations) / total_seconds if total_seconds else 0.0
    throughput_mib = None
    if definition.bytes_processed is not None and total_seconds:
        throughput_mib = (definition.bytes_processed * iterations) / total_seconds / (1024 * 1024)

    correctness: dict[str, Any] = {"ok": True, "detail": ""}
    if definition.verify is not None:
        try:
            definition.verify(last_result)
        except Exception as exc:  # noqa: BLE001 - surface the exact verification failure
            correctness = {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}

    memory = _measure_memory(definition.make_run)
    warnings: list[str] = []
    if latency["cv"] > tolerances.timing_warn_cv:
        warnings.append(f"latency CV {latency['cv']:.3f} exceeds {tolerances.timing_warn_cv:.3f}")
    p50 = latency["p50"]
    if p50 and latency["p99"] / p50 > tolerances.timing_warn_p99_over_p50:
        warnings.append(
            f"p99/p50 {latency['p99'] / p50:.1f} exceeds {tolerances.timing_warn_p99_over_p50:.1f}"
        )

    return BenchmarkResult(
        name=definition.name,
        events=definition.events,
        iterations=iterations,
        warmup=warmup,
        latency_ms=latency,
        throughput_events_per_s=throughput,
        throughput_mib_per_s=throughput_mib,
        memory=memory,
        correctness=correctness,
        input_fingerprint=definition.input_fingerprint,
        bytes_processed=definition.bytes_processed,
        metrics=dict(definition.metrics),
        warnings=warnings,
    )
