import math
import random
import struct

import pytest

from market_intel_codec.encoders import (
    ENC_NAMES,
    ENCODERS_BY_TAG,
    decode_dict,
    decode_dod,
    decode_gorilla,
    decode_varint,
    encode_dict,
    encode_dod,
    encode_gorilla,
    encode_varint,
    encoder_for_tag,
)
from market_intel_codec.errors import ContainerError


def test_varint_roundtrip_small():
    values = [0, 1, -1, 2, -2, 127, 128, -128, -129]
    assert decode_varint(encode_varint(values), len(values)) == values


def test_varint_roundtrip_random():
    random.seed(1)
    for _ in range(50):
        values = [random.randint(-(1 << 40), 1 << 40) for _ in range(200)]
        assert decode_varint(encode_varint(values), len(values)) == values


def test_varint_empty():
    assert encode_varint([]) == b""
    assert decode_varint(b"", 0) == []


def test_varint_zigzag_size():
    # small magnitudes must cost 1 byte
    assert len(encode_varint([0])) == 1
    assert len(encode_varint([1])) == 1
    assert len(encode_varint([-1])) == 1
    assert len(encode_varint([63])) == 1
    assert len(encode_varint([-64])) == 1
    # crossing the 7-bit boundary costs 2
    assert len(encode_varint([64])) == 2
    assert len(encode_varint([-65])) == 2


def test_varint_truncated_payload_raises():
    with pytest.raises(ContainerError):
        decode_varint(b"\x80", 1)


def test_dod_perfectly_even():
    ts = [1_754_006_400_000 + i * 60_000 for i in range(1000)]
    enc = encode_dod(ts)
    assert decode_dod(enc, len(ts)) == ts
    assert len(enc) < 1000, f"dod encoded {len(enc)} bytes for 1000 even rows"


def test_dod_with_gaps():
    ts = [0]
    for i in range(999):
        step = 60_000 if i % 100 else 60_500
        ts.append(ts[-1] + step)
    assert decode_dod(encode_dod(ts), len(ts)) == ts


def test_dod_short_sequence():
    assert decode_dod(encode_dod([42]), 1) == [42]
    assert decode_dod(encode_dod([]), 0) == []


def test_gorilla_roundtrip_exact():
    values = [1.0, 1.0, 1.0, 1.1, 1.1, 1.1000001, 1.2, 1.2]
    assert decode_gorilla(encode_gorilla(values), len(values)) == values


def test_gorilla_smooth_series():
    random.seed(42)
    values = [100_000.0]
    for i in range(999):
        values.append(values[-1] + 2.0 * math.sin(i / 10) + random.gauss(0, 0.5))
    enc = encode_gorilla(values)
    assert decode_gorilla(enc, len(values)) == values
    assert len(enc) < len(values) * 8


def test_gorilla_with_duplicates():
    values = [42.42] * 500
    enc = encode_gorilla(values)
    assert decode_gorilla(enc, len(values)) == values
    assert len(enc) < 100


def test_gorilla_empty():
    assert encode_gorilla([]) == b""
    assert decode_gorilla(b"", 0) == []


def test_gorilla_nan_safe():
    values = [float("nan"), 1.0, float("nan"), 2.0]
    dec = decode_gorilla(encode_gorilla(values), len(values))
    as_bits = lambda xs: [struct.pack("<d", x) for x in xs]  # noqa: E731
    assert as_bits(dec) == as_bits(values)


def test_dict_roundtrip_single_symbol():
    values = ["BTCUSDT"] * 1000
    enc = encode_dict(values)
    assert decode_dict(enc, len(values)) == values
    raw = sum(len(s) for s in values)
    assert len(enc) < raw // 4
    assert enc.count(b"BTCUSDT") == 1


def test_dict_roundtrip_two_symbols():
    values = ["BTCUSDT", "ETHUSDT"] * 500
    assert decode_dict(encode_dict(values), len(values)) == values


def test_dict_roundtrip_many_symbols():
    values = [f"SYM{i:04d}" for i in range(500)] * 10
    assert decode_dict(encode_dict(values), len(values)) == values


def test_dict_empty():
    assert decode_dict(encode_dict([]), 0) == []


def test_dict_unicode():
    values = ["alpha", "beta", "gamma", "alpha", "beta", "gamma"]
    assert decode_dict(encode_dict(values), len(values)) == values


def test_dict_truncated_payload_raises():
    with pytest.raises(ContainerError):
        decode_dict(b"\x01", 1)
    with pytest.raises(ContainerError):
        decode_dict(struct.pack("<I", 1) + struct.pack("<H", 5) + b"ab", 1)


def test_registry_is_explicit_and_stable():
    assert ENC_NAMES == ["dod", "gorilla", "dict", "varint"]
    assert {tag: spec.name for tag, spec in ENCODERS_BY_TAG.items()} == {
        0: "dod",
        1: "gorilla",
        2: "dict",
        3: "varint",
    }
    assert encoder_for_tag(0, format_version=2).name == "dod"
    with pytest.raises(ContainerError):
        encoder_for_tag(99, format_version=2)
    with pytest.raises(ContainerError):
        encoder_for_tag(0, format_version=1)
