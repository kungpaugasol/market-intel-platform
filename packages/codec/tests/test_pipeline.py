import math

import pytest

from market_intel_codec.errors import EncodingError
from market_intel_codec.pipeline import decode_ohlcv, encode_ohlcv


def make_rows(n=500, start_us=1_700_000_000_000_000):
    rows = []
    for i in range(n):
        base = 100.0 + math.sin(i / 25) * 2.0
        rows.append(
            {
                "timestamp": start_us + i * 60_000,
                "open": base,
                "high": base + 1.0,
                "low": base - 1.0,
                "close": base + 0.5,
                "volume": 10_000.0 + (i % 5) * 1_000.0,
            }
        )
    return rows


def test_pipeline_roundtrip():
    rows = make_rows(250)
    data = encode_ohlcv(rows)
    n, decoded = decode_ohlcv(data)
    assert n == 250
    for name in ("timestamp", "open", "high", "low", "close", "volume"):
        assert decoded[name] == [row[name] for row in rows]


def test_pipeline_with_symbols():
    rows = make_rows(100)
    symbols = ["BTCUSDT"] * 50 + ["ETHUSDT"] * 50
    n, decoded = decode_ohlcv(encode_ohlcv(rows, symbols=symbols))
    assert n == 100
    assert decoded["symbol"] == symbols


def test_pipeline_rejects_empty():
    with pytest.raises(EncodingError):
        encode_ohlcv([])


def test_pipeline_rejects_symbol_length_mismatch():
    with pytest.raises(EncodingError):
        encode_ohlcv(make_rows(3), symbols=["BTCUSDT"])


def test_pipeline_rejects_missing_column():
    rows = make_rows(3)
    del rows[0]["close"]
    with pytest.raises(EncodingError):
        encode_ohlcv(rows)
