from __future__ import annotations

import json

import pytest

from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_compute.signals import compute_pipeline
from market_intel_contracts import ids, schema
from market_intel_contracts.models import make_opportunity_event, make_signal_event

US = 1_700_000_000_000_000


def test_signal_id_excludes_computed_ts() -> None:
    kwargs = {
        "entity_id": "AAPL",
        "signal_type": "momentum",
        "value": 0.05,
        "confidence": 0.8,
        "window_start_ts_us": US - 1_000_000,
        "window_end_ts_us": US,
        "model_version": "momentum-v1",
    }
    first = make_signal_event(**kwargs, computed_ts_us=US + 1)
    second = make_signal_event(**kwargs, computed_ts_us=US + 999)
    assert first["signal_id"] == second["signal_id"]
    assert first["computed_ts_us"] != second["computed_ts_us"]
    assert schema.validate_signal_event(first) == []


def test_opportunity_id_excludes_computed_ts() -> None:
    kwargs = {
        "strategy": "xsec-rank",
        "subject": "AAPL",
        "ranking_score": 0.9,
        "horizon": "1d",
        "signal_ids": ["a" * 32],
        "model_version": "rank-v1",
    }
    first = make_opportunity_event(**kwargs, computed_ts_us=US)
    second = make_opportunity_event(**kwargs, computed_ts_us=US + 50_000)
    assert first["opportunity_id"] == second["opportunity_id"]
    assert schema.validate_opportunity_event(first) == []
    assert first["window_start_ts_us"] <= first["window_end_ts_us"]


def test_models_carry_version_window_and_metadata() -> None:
    signal = make_signal_event(
        entity_id="AAPL",
        signal_type="volatility",
        value=0.2,
        confidence=1.0,
        window_start_ts_us=US - 5,
        window_end_ts_us=US,
        model_version="volatility-v1",
        metadata={"operator": "volatility"},
        upstream_event_ids=["e1"],
    )
    assert signal["model_version"] == "volatility-v1"
    assert signal["metadata"] == {"operator": "volatility"}
    assert signal["watermark_us"] == US

    opportunity = make_opportunity_event(
        strategy="xsec-rank",
        subject="AAPL",
        ranking_score=1.0,
        horizon="5d",
        signal_ids=[signal["signal_id"]],
        computed_ts_us=US,
        model_version="rank-v1",
        rationale=json.dumps({"reason": "test"}, sort_keys=True),
        metadata={"raw_score": "0.2"},
    )
    assert opportunity["rationale"]
    assert opportunity["metadata"]["raw_score"] == "0.2"
    assert schema.validate_opportunity_event(opportunity) == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"confidence": 1.2},
        {"value": float("nan")},
        {"window_start_ts_us": US + 1, "window_end_ts_us": US},
    ],
)
def test_signal_model_rejects_invalid(kwargs) -> None:
    base = {
        "entity_id": "AAPL",
        "signal_type": "momentum",
        "value": 0.1,
        "confidence": 0.5,
        "window_start_ts_us": US - 1,
        "window_end_ts_us": US,
    }
    base.update(kwargs)
    with pytest.raises(ValueError):
        make_signal_event(**base)


def test_opportunity_id_is_order_independent_of_time() -> None:
    assert ids.opportunity_id(
        strategy="xsec", subject="AAPL", horizon="1d", model_version="v1"
    ) == ids.opportunity_id(
        strategy="xsec",
        subject="AAPL",
        horizon="1d",
        model_version="v1",
        computed_ts_us=US,
    )


def test_default_pipeline_emits_valid_records() -> None:
    records = [
        {
            "event_id": f"e{i}",
            "entity_id": entity,
            "event_ts_us": 1_000 + i,
            "seq": i,
            "ingest_ts_us": 2_000 + i,
            "close": 100.0 + i + offset,
        }
        for entity, offset in (("AAPL", 0.0), ("MSFT", 5.0))
        for i in range(10)
    ]
    signals, opportunities = compute_pipeline(
        records, default_signal_specs(), default_opportunity_specs(), watermark_us=0
    )
    assert signals
    assert opportunities
    for signal in signals:
        assert schema.validate_signal_event(signal) == []
    for opportunity in opportunities:
        assert schema.validate_opportunity_event(opportunity) == []
