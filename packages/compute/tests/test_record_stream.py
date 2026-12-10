import operator

import pytest

from market_intel_compute.runners import RecordStream


def records():
    return [
        {"symbol": "AAPL", "value": 1.0, "qty": 10},
        {"symbol": "AAPL", "value": 2.0, "qty": 20},
        {"symbol": "MSFT", "value": 10.0, "qty": 5},
        {"symbol": "MSFT", "value": 20.0, "qty": 5},
    ]


def test_filter_and_map_collect():
    out = (
        RecordStream.from_records(records())
        .filter(lambda r: r["symbol"] == "AAPL")
        .map(lambda r: {**r, "value": r["value"] * 10})
        .collect()
    )
    assert [r["value"] for r in out] == [10.0, 20.0]


def test_reduce_is_strategy_independent():
    stream = RecordStream.from_records(records()).filter(lambda r: r["qty"] > 5)
    walk = stream.reduce("value", operator.add, 0.0, strategy="walk")
    gen = stream.reduce("value", operator.add, 0.0, strategy="codegen")
    assert walk == gen == 3.0


def test_reduce_honours_init_and_empty():
    stream = RecordStream.from_records(records())
    assert stream.reduce("value", operator.add, 100.0, strategy="codegen") == 133.0
    empty = RecordStream.from_records([])
    assert empty.reduce("value", operator.add, 7.0, strategy="walk") == 7.0


def test_count_and_len():
    stream = RecordStream.from_records(records()).filter(lambda r: r["symbol"] == "MSFT")
    assert stream.count() == 2
    assert len(stream) == 4  # source length is unchanged


def test_missing_field_raises():
    with pytest.raises(KeyError):
        RecordStream.from_records(records()).reduce("nope", operator.add, 0.0)
