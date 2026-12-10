from __future__ import annotations

import pytest
from benchmarks.harness import (
    BenchmarkDefinition,
    Tolerances,
    fingerprint_bytes,
    percentile,
    run_benchmark,
    summarize_latencies,
)
from benchmarks.run import ProfileConfig, run_suite
from benchmarks.workloads import fusion_definitions, pipeline_definitions


def test_nearest_rank_percentiles() -> None:
    values = [1.0, 2.0, 3.0, 4.0, 5.0]
    assert percentile(values, 0.50) == 3.0
    assert percentile(values, 0.95) == 5.0
    assert percentile(values, 0.99) == 5.0
    assert percentile([1.0, 2.0, 3.0, 4.0], 0.50) == 2.0
    with pytest.raises(ValueError):
        percentile([], 0.5)


def test_latency_summary_has_percentiles_and_cv() -> None:
    summary = summarize_latencies([1_000_000, 2_000_000, 3_000_000, 4_000_000])
    assert summary["p50"] == pytest.approx(2.0)
    assert summary["p95"] == pytest.approx(4.0)
    assert summary["p99"] == pytest.approx(4.0)
    assert summary["mean"] == pytest.approx(2.5)
    assert summary["cv"] > 0.0


def test_fingerprint_is_stable() -> None:
    assert fingerprint_bytes(b"abc") == fingerprint_bytes(b"abc")
    assert fingerprint_bytes(b"abc") != fingerprint_bytes(b"abd")
    assert len(fingerprint_bytes(b"abc")) == 32


def test_run_benchmark_records_correctness_throughput_and_memory() -> None:
    def verify(result: int) -> None:
        assert result == 4950

    definition = BenchmarkDefinition(
        name="add",
        events=1_000,
        make_run=lambda: lambda: sum(range(100)),
        verify=verify,
        bytes_processed=8_000,
        input_fingerprint="deadbeef",
    )
    result = run_benchmark(definition, iterations=5, warmup=1, tolerances=Tolerances())
    assert result.correctness["ok"] is True
    assert result.throughput_events_per_s > 0
    assert result.throughput_mib_per_s is not None
    assert result.memory["peak_bytes"] >= result.memory["steady_bytes"] >= 0
    assert result.latency_ms["p50"] <= result.latency_ms["p95"] <= result.latency_ms["p99"]
    assert result.input_fingerprint == "deadbeef"


def test_run_benchmark_surfaces_verification_failure() -> None:
    def fail(_result: int) -> None:
        raise AssertionError("mismatch")

    definition = BenchmarkDefinition(
        name="bad",
        events=1,
        make_run=lambda: lambda: 1,
        verify=fail,
    )
    result = run_benchmark(definition, iterations=2, warmup=0, tolerances=Tolerances())
    assert result.correctness["ok"] is False
    assert "mismatch" in result.correctness["detail"]


def test_suite_report_is_complete_and_inputs_are_fixed() -> None:
    profile = ProfileConfig(
        name="test",
        fusion_events=2_000,
        pipeline_entities=2,
        pipeline_rows_per_entity=12,
        pipeline_chunk_size=4,
        codec_rows=100,
        iterations=3,
        warmup=1,
    )
    report = run_suite(
        profile=profile,
        tolerances=Tolerances(),
        label="unit",
        notes="smoke",
    )

    names = {benchmark["name"] for benchmark in report["benchmarks"]}
    assert {
        "fusion_codegen",
        "fusion_walk",
        "fusion_rowwise",
        "pipeline_batch",
        "pipeline_stream",
        "e2e_stream_service",
        "codec_encode_ohlcv",
        "codec_decode_ohlcv",
    } <= names
    assert all(benchmark["correctness"]["ok"] for benchmark in report["benchmarks"])
    assert all(benchmark["input_fingerprint"] for benchmark in report["benchmarks"])
    assert all(benchmark["throughput_events_per_s"] > 0 for benchmark in report["benchmarks"])

    codec = next(
        benchmark for benchmark in report["benchmarks"] if benchmark["name"] == "codec_encode_ohlcv"
    )
    assert codec["metrics"]["compression_ratio"] > 0.0
    assert codec["metrics"]["encoded_bytes"] == codec["bytes_processed"]
    assert report["tolerances"]["numeric_rtol"] == 1e-12
    assert report["metadata"]["hardware"]["platform"]

    labels = {comparison["label"] for comparison in report["comparisons"]}
    assert {
        "codegen_vs_rowwise",
        "codegen_vs_walk",
        "codegen_vs_eager",
        "stream_vs_batch",
    } <= labels

    first = [item.input_fingerprint for item in fusion_definitions(2_000, Tolerances())]
    second = [item.input_fingerprint for item in fusion_definitions(2_000, Tolerances())]
    assert first == second

    first_pipeline = [
        item.input_fingerprint
        for item in pipeline_definitions(2, 12, chunk_size=4, tolerances=Tolerances())
    ]
    second_pipeline = [
        item.input_fingerprint
        for item in pipeline_definitions(2, 12, chunk_size=4, tolerances=Tolerances())
    ]
    assert first_pipeline == second_pipeline
