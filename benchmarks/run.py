"""Run the Stage 4 benchmark suite and write a reproducible JSON report.

Example:
    PYTHONHASHSEED=0 taskset -c 0-3 uv run python -m benchmarks.run \
        --profile standard --label workstation-01
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .baseline import (
    RegressionThresholds,
    compare_report,
    load_baseline,
    save_baseline,
)
from .harness import BenchmarkResult, Tolerances, metadata, run_benchmark
from .workloads import (
    COMPARISONS,
    codec_definitions,
    e2e_definitions,
    fusion_definitions,
    pipeline_definitions,
)

__all__ = ["PROFILES", "ProfileConfig", "main", "run_suite"]


@dataclass(frozen=True)
class ProfileConfig:
    name: str
    fusion_events: int
    pipeline_entities: int
    pipeline_rows_per_entity: int
    pipeline_chunk_size: int
    codec_rows: int
    iterations: int
    warmup: int

    def as_dict(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "fusion_events": self.fusion_events,
            "pipeline_entities": self.pipeline_entities,
            "pipeline_rows_per_entity": self.pipeline_rows_per_entity,
            "pipeline_chunk_size": self.pipeline_chunk_size,
            "codec_rows": self.codec_rows,
            "iterations": self.iterations,
            "warmup": self.warmup,
        }


PROFILES: dict[str, ProfileConfig] = {
    "quick": ProfileConfig(
        name="quick",
        fusion_events=50_000,
        pipeline_entities=2,
        pipeline_rows_per_entity=80,
        pipeline_chunk_size=64,
        codec_rows=2_000,
        iterations=10,
        warmup=2,
    ),
    "standard": ProfileConfig(
        name="standard",
        fusion_events=500_000,
        pipeline_entities=6,
        pipeline_rows_per_entity=400,
        pipeline_chunk_size=256,
        codec_rows=50_000,
        iterations=40,
        warmup=5,
    ),
    "full": ProfileConfig(
        name="full",
        fusion_events=2_000_000,
        pipeline_entities=12,
        pipeline_rows_per_entity=1_500,
        pipeline_chunk_size=512,
        codec_rows=250_000,
        iterations=100,
        warmup=10,
    ),
}


def _comparisons(results: list[BenchmarkResult]) -> list[dict[str, Any]]:
    by_name = {result.name: result for result in results}
    comparisons: list[dict[str, Any]] = []
    for candidate, baseline, label in COMPARISONS:
        if candidate not in by_name or baseline not in by_name:
            continue
        current = by_name[candidate]
        reference = by_name[baseline]
        p50_speedup = (
            reference.latency_ms["p50"] / current.latency_ms["p50"]
            if current.latency_ms["p50"]
            else 0.0
        )
        mean_speedup = (
            reference.latency_ms["mean"] / current.latency_ms["mean"]
            if current.latency_ms["mean"]
            else 0.0
        )
        throughput_ratio = (
            current.throughput_events_per_s / reference.throughput_events_per_s
            if reference.throughput_events_per_s
            else 0.0
        )
        comparisons.append(
            {
                "label": label,
                "candidate": candidate,
                "baseline": baseline,
                "speedup_p50": p50_speedup,
                "speedup_mean": mean_speedup,
                "throughput_ratio": throughput_ratio,
            }
        )
    return comparisons


def run_suite(
    *,
    profile: ProfileConfig,
    tolerances: Tolerances,
    label: str,
    notes: str,
) -> dict[str, Any]:
    definitions = [
        *fusion_definitions(profile.fusion_events, tolerances),
        *pipeline_definitions(
            profile.pipeline_entities,
            profile.pipeline_rows_per_entity,
            chunk_size=profile.pipeline_chunk_size,
            tolerances=tolerances,
        ),
        *e2e_definitions(
            profile.pipeline_entities,
            profile.pipeline_rows_per_entity,
            chunk_size=profile.pipeline_chunk_size,
            tolerances=tolerances,
        ),
        *codec_definitions(profile.codec_rows, tolerances),
    ]
    results = [
        run_benchmark(
            definition,
            iterations=profile.iterations,
            warmup=profile.warmup,
            tolerances=tolerances,
        )
        for definition in definitions
    ]
    comparisons = _comparisons(results)
    warnings: list[str] = []
    for result in results:
        warnings.extend(f"{result.name}: {warning}" for warning in result.warnings)
    return {
        "schema_version": 1,
        "metadata": metadata(label=label, notes=notes, profile=profile.name),
        "config": profile.as_dict(),
        "tolerances": tolerances.as_dict(),
        "benchmarks": [result.as_dict() for result in results],
        "comparisons": comparisons,
        "warnings": warnings,
    }


def _print_summary(report: dict[str, Any], output: Path | None) -> None:
    print(
        f"profile={report['config']['name']} iterations={report['config']['iterations']} "
        f"warmup={report['config']['warmup']}"
    )
    header = (
        f"{'benchmark':28} {'events':>9} {'p50 ms':>9} {'p95 ms':>9} "
        f"{'p99 ms':>9} {'events/s':>12} {'peak MiB':>9} {'steady MiB':>10} ok"
    )
    print(header)
    print("-" * len(header))
    for result in report["benchmarks"]:
        latency = result["latency_ms"]
        memory = result["memory"]
        print(
            f"{result['name']:28} {result['events']:>9} {latency['p50']:>9.3f} "
            f"{latency['p95']:>9.3f} {latency['p99']:>9.3f} "
            f"{result['throughput_events_per_s']:>12.1f} "
            f"{memory['peak_mib']:>9.2f} {memory['steady_mib']:>10.2f} "
            f"{'yes' if result['correctness']['ok'] else 'NO'}"
        )
    metric_lines = [
        (result["name"], result.get("metrics", {}))
        for result in report["benchmarks"]
        if result.get("metrics")
    ]
    if metric_lines:
        print("\nmetrics")
        for name, metrics in metric_lines:
            rendered = ", ".join(f"{key}={value:.4g}" for key, value in sorted(metrics.items()))
            print(f"  {name:28} {rendered}")
    if report["comparisons"]:
        print("\ncomparisons")
        for comparison in report["comparisons"]:
            print(
                f"  {comparison['label']:24} "
                f"p50 {comparison['speedup_p50']:.3f}x  "
                f"mean {comparison['speedup_mean']:.3f}x  "
                f"throughput {comparison['throughput_ratio']:.3f}x"
            )
    gate = report.get("baseline")
    if gate:
        if not gate.get("enabled", False):
            print("\nbaseline gate skipped")
        elif gate["failures"]:
            print("\nbaseline regressions")
            for failure in gate["failures"]:
                print(f"  - {failure}")
        else:
            print("\nbaseline gate passed")
        for warning in gate.get("warnings", []):
            print(f"  ! {warning}")
    if report["warnings"]:
        print("\nwarnings")
        for warning in report["warnings"]:
            print(f"  - {warning}")
    if output is not None:
        print(f"\nresult written to {output}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stage 4 benchmark suite")
    parser.add_argument("--profile", choices=sorted(PROFILES), default="standard")
    parser.add_argument("--iterations", type=int, default=None)
    parser.add_argument("--warmup", type=int, default=None)
    parser.add_argument("--label", default="local")
    parser.add_argument("--notes", default="")
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--no-output", action="store_true")
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="compare portable ratios/fingerprints against this committed baseline",
    )
    parser.add_argument(
        "--update-baseline",
        type=Path,
        default=None,
        help="write the current portable snapshot as the new baseline",
    )
    parser.add_argument(
        "--regression-tolerance",
        type=float,
        default=0.5,
        help="allow ratios to drift down by this fraction before failing (default 0.5)",
    )
    parser.add_argument(
        "--allow-regression",
        action="store_true",
        help="report baseline regressions but still exit 0",
    )
    parser.add_argument(
        "--allow-mismatch",
        action="store_true",
        help="exit 0 even if a correctness verification fails",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    base = PROFILES[args.profile]
    profile = ProfileConfig(
        name=base.name,
        fusion_events=base.fusion_events,
        pipeline_entities=base.pipeline_entities,
        pipeline_rows_per_entity=base.pipeline_rows_per_entity,
        pipeline_chunk_size=base.pipeline_chunk_size,
        codec_rows=base.codec_rows,
        iterations=args.iterations if args.iterations is not None else base.iterations,
        warmup=args.warmup if args.warmup is not None else base.warmup,
    )
    report = run_suite(
        profile=profile,
        tolerances=Tolerances(),
        label=args.label,
        notes=args.notes,
    )

    if args.update_baseline is not None:
        saved = save_baseline(report, args.update_baseline)
        print(f"baseline written to {saved}")

    if args.baseline is not None:
        try:
            baseline = load_baseline(args.baseline)
        except (OSError, ValueError) as exc:
            print(f"baseline unavailable ({exc}); gate skipped", file=sys.stderr)
        else:
            report["baseline"] = compare_report(
                report,
                baseline,
                RegressionThresholds(ratio_tolerance=args.regression_tolerance),
            )

    output: Path | None = None
    if not args.no_output:
        output = args.output
        if output is None:
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            output = Path("benchmarks/results") / f"{stamp}-{profile.name}.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    _print_summary(report, output)
    failures = [
        result["name"] for result in report["benchmarks"] if not result["correctness"]["ok"]
    ]
    if failures and not args.allow_mismatch:
        print(f"correctness failures: {', '.join(failures)}", file=sys.stderr)
        return 1
    gate = report.get("baseline")
    if gate and gate["failures"] and not args.allow_regression:
        print("baseline regression gate failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
