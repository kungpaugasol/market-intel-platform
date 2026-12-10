"""Baseline tracking and regression gates for benchmark reports.

Absolute latency is machine-specific, so the gate compares only *portable*
signals against a committed baseline: fixed-input fingerprints, fused-vs-unfused
and stream-vs-batch ratios, and codec compression. A ratio may drift down by at
most ``ratio_tolerance`` (relative) before the run fails. Correctness failures
are handled separately by the runner.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

__all__ = [
    "BASELINE_SCHEMA_VERSION",
    "RegressionThresholds",
    "baseline_snapshot",
    "compare_report",
    "load_baseline",
    "save_baseline",
]

BASELINE_SCHEMA_VERSION = 1
_TRACKED_METRICS = ("compression_ratio", "bytes_per_row")


@dataclass(frozen=True)
class RegressionThresholds:
    ratio_tolerance: float = 0.5

    def __post_init__(self) -> None:
        if not 0.0 <= self.ratio_tolerance < 1.0:
            raise ValueError("ratio_tolerance must be in [0, 1)")


def _portable_view(report: dict[str, Any]) -> dict[str, Any]:
    inputs = {
        benchmark["name"]: benchmark["input_fingerprint"] for benchmark in report["benchmarks"]
    }
    comparisons = {
        comparison["label"]: {
            "speedup_p50": comparison["speedup_p50"],
            "throughput_ratio": comparison["throughput_ratio"],
        }
        for comparison in report.get("comparisons", [])
    }
    metrics: dict[str, dict[str, float]] = {}
    for benchmark in report["benchmarks"]:
        found = {
            key: float(benchmark["metrics"][key])
            for key in _TRACKED_METRICS
            if key in benchmark.get("metrics", {})
        }
        if found:
            metrics[benchmark["name"]] = found
    return {
        "profile": str(report["config"]["name"]),
        "inputs": inputs,
        "comparisons": comparisons,
        "metrics": metrics,
    }


def baseline_snapshot(report: dict[str, Any]) -> dict[str, Any]:
    view = _portable_view(report)
    return {
        "schema_version": BASELINE_SCHEMA_VERSION,
        "profile": view["profile"],
        "created_utc": datetime.now(UTC).isoformat(),
        "inputs": view["inputs"],
        "comparisons": view["comparisons"],
        "metrics": view["metrics"],
    }


def load_baseline(path: str | Path) -> dict[str, Any]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schema_version") != BASELINE_SCHEMA_VERSION:
        raise ValueError(f"unsupported baseline schema in {path}")
    return data


def save_baseline(report: dict[str, Any], path: str | Path) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(baseline_snapshot(report), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return target


def compare_report(
    report: dict[str, Any],
    baseline: dict[str, Any],
    thresholds: RegressionThresholds,
) -> dict[str, Any]:
    current = _portable_view(report)
    failures: list[str] = []
    warnings: list[str] = []
    checks: list[dict[str, Any]] = []

    if current["profile"] != baseline.get("profile"):
        warning = (
            f"baseline profile {baseline.get('profile')!r} != run profile "
            f"{current['profile']!r}; regression gate skipped"
        )
        warnings.append(warning)
        return {
            "enabled": False,
            "profile_match": False,
            "failures": [],
            "warnings": warnings,
            "checks": [],
        }

    for name, expected in sorted(baseline.get("inputs", {}).items()):
        actual = current["inputs"].get(name)
        ok = actual == expected
        checks.append(
            {"kind": "fingerprint", "name": name, "baseline": expected, "current": actual}
        )
        if not ok:
            failures.append(f"{name}: input fingerprint changed ({actual} != {expected})")

    lower = 1.0 - thresholds.ratio_tolerance
    for label, expected in sorted(baseline.get("comparisons", {}).items()):
        actual = current["comparisons"].get(label)
        if actual is None:
            warnings.append(f"{label}: comparison missing from current run")
            continue
        for key, baseline_value in sorted(expected.items()):
            floor = float(baseline_value) * lower
            value = float(actual.get(key, 0.0))
            ok = value >= floor
            checks.append(
                {
                    "kind": "comparison",
                    "name": f"{label}.{key}",
                    "baseline": float(baseline_value),
                    "floor": floor,
                    "current": value,
                }
            )
            if not ok:
                tolerance = f"{thresholds.ratio_tolerance:.0%}"
                failures.append(
                    f"{label}.{key}: {value:.4f} below baseline floor {floor:.4f} "
                    f"(baseline {float(baseline_value):.4f}, tolerance {tolerance})"
                )

    for name, expected_metrics in sorted(baseline.get("metrics", {}).items()):
        actual_metrics = current["metrics"].get(name, {})
        for key, baseline_value in sorted(expected_metrics.items()):
            floor = float(baseline_value) * lower
            value = float(actual_metrics.get(key, 0.0))
            ok = value >= floor
            checks.append(
                {
                    "kind": "metric",
                    "name": f"{name}.{key}",
                    "baseline": float(baseline_value),
                    "floor": floor,
                    "current": value,
                }
            )
            if not ok:
                tolerance = f"{thresholds.ratio_tolerance:.0%}"
                failures.append(
                    f"{name}.{key}: {value:.4f} below baseline floor {floor:.4f} "
                    f"(baseline {float(baseline_value):.4f}, tolerance {tolerance})"
                )

    return {
        "enabled": True,
        "profile_match": True,
        "tolerance": thresholds.ratio_tolerance,
        "failures": failures,
        "warnings": warnings,
        "checks": checks,
    }
