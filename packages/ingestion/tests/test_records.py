import math
from dataclasses import replace
from datetime import date

import pytest

from market_intel_contracts.schema import validate_batch_record
from market_intel_ingestion.batch.records import (
    bar_event_ts_us,
    build_bar_batch_record,
    validate_bar,
)
from market_intel_ingestion.batch.sources import Bar


def make_bar(symbol="aapl", day=date(2026, 1, 5)):
    return Bar(
        symbol=symbol,
        date=day,
        open=100.0,
        high=102.0,
        low=99.0,
        close=101.0,
        volume=12345.0,
    )


def build(bar, ingest_ts_us=1_700_000_000_000_000):
    return build_bar_batch_record(
        bar,
        run_id="run",
        batch_id="batch",
        ingest_ts_us=ingest_ts_us,
    )


def test_record_is_valid_contract():
    assert validate_batch_record(build(make_bar())) == []


def test_event_id_is_deterministic_across_runs():
    a = build_bar_batch_record(
        make_bar(),
        run_id="run-a",
        batch_id="batch-a",
        ingest_ts_us=1_700_000_000_000_000,
    )
    b = build_bar_batch_record(
        make_bar(),
        run_id="run-b",
        batch_id="batch-b",
        ingest_ts_us=1_800_000_000_000_000,
    )
    assert a["event_id"] == b["event_id"]
    assert a["batch_id"] != b["batch_id"]


def test_entity_is_canonicalized():
    assert build(make_bar(symbol="xnas:aapl"))["entity_id"] == "XNAS:AAPL"


def test_event_ts_matches_bar_date():
    day = date(2026, 1, 5)
    record = build(make_bar(day=day))
    assert record["event_ts_us"] == bar_event_ts_us(day)
    assert record["payload"]["bar_start_ts_us"] == record["event_ts_us"]


def test_validate_accepts_good_bar():
    assert validate_bar(make_bar()) == []


def test_validate_rejects_non_bar():
    errors = validate_bar({"symbol": "AAPL"})
    assert len(errors) == 1
    assert "expected Bar" in errors[0]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("symbol", ""),
        ("symbol", "   "),
        ("date", "2026-01-05"),
        ("interval", ""),
        ("open", 0.0),
        ("high", -1.0),
        ("low", math.nan),
        ("close", math.inf),
        ("volume", -1.0),
        ("volume", math.nan),
    ],
)
def test_validate_rejects_malformed_values(field, value):
    bad = replace(make_bar(), **{field: value})
    errors = validate_bar(bad)
    assert errors, f"{field}={value!r} should be rejected"


def test_validate_rejects_inverted_high_low():
    bad = replace(make_bar(), high=90.0, low=110.0)
    assert any("high must be >= low" in error for error in validate_bar(bad))


def test_build_rejects_malformed_bar():
    with pytest.raises(ValueError, match="invalid bar"):
        build(replace(make_bar(), close=math.nan))
