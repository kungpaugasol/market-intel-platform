from __future__ import annotations

from pathlib import Path

import pytest
from benchmarks.baseline import (
    RegressionThresholds,
    baseline_snapshot,
    compare_report,
    load_baseline,
    save_baseline,
)


def _report() -> dict:
    return {
        "config": {"name": "unit"},
        "benchmarks": [
            {
                "name": "fusion_codegen",
                "input_fingerprint": "aaa",
                "metrics": {},
            },
            {
                "name": "codec_encode_ohlcv",
                "input_fingerprint": "bbb",
                "metrics": {"compression_ratio": 2.0, "bytes_per_row": 10.0},
            },
        ],
        "comparisons": [
            {
                "label": "codegen_vs_walk",
                "speedup_p50": 3.0,
                "speedup_mean": 3.0,
                "throughput_ratio": 3.0,
            }
        ],
    }


def test_snapshot_is_portable_and_round_trips(tmp_path: Path) -> None:
    report = _report()
    snapshot = baseline_snapshot(report)
    assert snapshot["profile"] == "unit"
    assert snapshot["inputs"] == {"fusion_codegen": "aaa", "codec_encode_ohlcv": "bbb"}
    assert snapshot["metrics"]["codec_encode_ohlcv"]["compression_ratio"] == 2.0

    path = save_baseline(report, tmp_path / "baseline.json")
    loaded = load_baseline(path)
    assert loaded["schema_version"] == snapshot["schema_version"]
    assert loaded["comparisons"] == snapshot["comparisons"]


def test_matching_report_passes_gate() -> None:
    report = _report()
    result = compare_report(report, baseline_snapshot(report), RegressionThresholds())
    assert result["enabled"] is True
    assert result["failures"] == []
    assert result["checks"]


def test_ratio_regression_fails_gate() -> None:
    baseline = baseline_snapshot(_report())
    report = _report()
    report["comparisons"][0]["speedup_p50"] = 1.0
    result = compare_report(report, baseline, RegressionThresholds(ratio_tolerance=0.5))
    assert result["failures"]
    assert any("codegen_vs_walk.speedup_p50" in failure for failure in result["failures"])


def test_fingerprint_drift_fails_gate() -> None:
    baseline = baseline_snapshot(_report())
    report = _report()
    report["benchmarks"][0]["input_fingerprint"] = "changed"
    result = compare_report(report, baseline, RegressionThresholds())
    assert any("input fingerprint changed" in failure for failure in result["failures"])


def test_compression_regression_fails_gate() -> None:
    baseline = baseline_snapshot(_report())
    report = _report()
    report["benchmarks"][1]["metrics"]["compression_ratio"] = 0.5
    result = compare_report(report, baseline, RegressionThresholds())
    assert any("compression_ratio" in failure for failure in result["failures"])


def test_profile_mismatch_skips_gate() -> None:
    baseline = baseline_snapshot(_report())
    report = _report()
    report["config"]["name"] = "other"
    result = compare_report(report, baseline, RegressionThresholds())
    assert result["enabled"] is False
    assert result["failures"] == []
    assert result["warnings"]


def test_invalid_tolerance_rejected() -> None:
    with pytest.raises(ValueError):
        RegressionThresholds(ratio_tolerance=1.0)
