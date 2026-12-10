"""Schema rule tests covering the canonical contract invariants."""

from __future__ import annotations

import math
from typing import Any

import pytest

from market_intel_contracts import ids, schema

US = 1_700_000_000_000_000


def make_market_event(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "entity_id": "AAPL",
        "entity_type": "EQUITY",
        "event_type": "TRADE",
        "event_ts_us": US,
        "ingest_ts_us": US + 50_000,
        "seq": 7,
        "source": "feed-a",
        "schema_version": "1.0",
        "payload": {"price": 100.5, "quantity": 10, "side": "BUY"},
    }
    record.update(overrides)
    record["event_id"] = ids.event_id(
        source=record["source"],
        entity_id=record["entity_id"],
        event_type=record["event_type"],
        event_ts_us=record["event_ts_us"],
        seq=record["seq"],
    )
    return record


def make_signal(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "entity_id": "AAPL",
        "signal_type": "momentum",
        "value": 0.12,
        "confidence": 0.8,
        "window_start_ts_us": US - 60_000_000,
        "window_end_ts_us": US,
        "computed_ts_us": US + 1,
        "model_version": "momentum-v1",
        "schema_version": "1.0",
    }
    record.update(overrides)
    record["signal_id"] = ids.signal_id(
        signal_type=record["signal_type"],
        entity_id=record["entity_id"],
        window_end_ts_us=record["window_end_ts_us"],
        model_version=record["model_version"],
    )
    return record


def make_opportunity(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "strategy": "xsec-rank",
        "subject": "AAPL",
        "ranking_score": 0.92,
        "horizon": "1d",
        "computed_ts_us": US,
        "model_version": "rank-v1",
        "schema_version": "1.0",
    }
    record.update(overrides)
    record["opportunity_id"] = ids.opportunity_id(
        strategy=record["strategy"],
        subject=record["subject"],
        horizon=record["horizon"],
        computed_ts_us=record["computed_ts_us"],
        model_version=record["model_version"],
    )
    return record


def make_batch_record(**overrides: Any) -> dict[str, Any]:
    record = make_market_event()
    record.update({"batch_id": "batch-1", "run_id": "run-1"})
    record.update(overrides)
    return record


# --- MarketEvent -----------------------------------------------------------


def test_valid_market_event() -> None:
    assert schema.validate_market_event(make_market_event()) == []


def test_market_event_missing_field() -> None:
    record = make_market_event()
    del record["source"]
    assert any("missing required field: source" in e for e in schema.validate_market_event(record))


def test_market_event_rejects_nonpositive_timestamp() -> None:
    record = make_market_event()
    record["event_ts_us"] = 0
    assert any("event_ts_us" in e for e in schema.validate_market_event(record))


def test_market_event_rejects_bad_schema_version() -> None:
    record = make_market_event(schema_version="1")
    assert any("schema_version" in e for e in schema.validate_market_event(record))


def test_market_event_rejects_unknown_entity_type() -> None:
    record = make_market_event(entity_type="BOND")
    assert any("entity_type" in e for e in schema.validate_market_event(record))


def test_market_event_rejects_id_mismatch() -> None:
    record = make_market_event()
    record["seq"] += 1
    assert any("event_id does not match" in e for e in schema.validate_market_event(record))


def test_market_event_quote_requires_ordered_prices() -> None:
    record = make_market_event(
        event_type="QUOTE",
        payload={"bid_price": 101.0, "ask_price": 100.0, "bid_quantity": 1, "ask_quantity": 1},
    )
    assert any("ask_price" in e for e in schema.validate_market_event(record))


def test_market_event_bar_is_valid() -> None:
    record = make_market_event(
        event_type="BAR",
        payload={
            "interval": "1m",
            "bar_start_ts_us": US,
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 100.0,
        },
    )
    assert schema.validate_market_event(record) == []


# --- SignalEvent -----------------------------------------------------------


def test_valid_signal_event() -> None:
    assert schema.validate_signal_event(make_signal()) == []


def test_signal_rejects_confidence_out_of_range() -> None:
    assert any("confidence" in e for e in schema.validate_signal_event(make_signal(confidence=1.5)))


def test_signal_rejects_nonfinite_value() -> None:
    assert any("finite" in e for e in schema.validate_signal_event(make_signal(value=math.inf)))


def test_signal_rejects_inverted_window() -> None:
    record = make_signal(window_start_ts_us=US, window_end_ts_us=US - 1)
    assert any("window_start_ts_us" in e for e in schema.validate_signal_event(record))


def test_signal_rejects_id_mismatch() -> None:
    record = make_signal()
    record["model_version"] = "momentum-v2"
    assert any("signal_id does not match" in e for e in schema.validate_signal_event(record))


# --- OpportunityEvent ------------------------------------------------------


def test_valid_opportunity_event() -> None:
    assert schema.validate_opportunity_event(make_opportunity()) == []


def test_opportunity_rejects_nonfinite_score() -> None:
    record = make_opportunity(ranking_score=math.nan)
    assert any("ranking_score" in e for e in schema.validate_opportunity_event(record))


def test_opportunity_rejects_id_mismatch() -> None:
    record = make_opportunity()
    record["horizon"] = "5d"
    assert any(
        "opportunity_id does not match" in e for e in schema.validate_opportunity_event(record)
    )


# --- BatchRecord -----------------------------------------------------------


def test_valid_batch_record() -> None:
    assert schema.validate_batch_record(make_batch_record()) == []


def test_batch_record_does_not_model_storage_fields() -> None:
    assert "partition_date" not in schema.BATCH_RECORD_FIELDS


def test_batch_ignores_unmodeled_storage_metadata() -> None:
    assert schema.validate_batch_record(make_batch_record(partition_date="2026-12-10")) == []


def test_batch_rejects_missing_run_id() -> None:
    record = make_batch_record()
    del record["run_id"]
    assert any("run_id" in e for e in schema.validate_batch_record(record))


# --- dispatch / assert -----------------------------------------------------


def test_assert_valid_raises_with_all_errors() -> None:
    with pytest.raises(ValueError):
        schema.assert_valid("market", {"entity_id": "AAPL"})


def test_validate_unknown_kind_raises() -> None:
    with pytest.raises(ValueError):
        schema.validate("nope", {})
