import struct

import pytest

from market_intel_codec.container import (
    FORMAT_VERSION,
    MAGIC,
    T_FLOAT,
    T_INT,
    T_STR,
    Column,
    decode_container,
    encode_container,
    read_container,
    write_container,
)
from market_intel_codec.encoders import ENCODERS
from market_intel_codec.errors import (
    ContainerError,
    TruncatedContainerError,
    UnsupportedContainerVersion,
)


def make_columns():
    ts = [1_700_000_000_000 + i * 1000 for i in range(10)]
    prices = [100.0 + i * 0.5 for i in range(10)]
    symbols = ["BTCUSDT", "ETHUSDT"] * 5
    return [
        Column("timestamp", T_INT, ENCODERS["dod"].tag, ENCODERS["dod"].encode(ts)),
        Column("close", T_FLOAT, ENCODERS["gorilla"].tag, ENCODERS["gorilla"].encode(prices)),
        Column("symbol", T_STR, ENCODERS["dict"].tag, ENCODERS["dict"].encode(symbols)),
    ]


def test_roundtrip():
    columns = make_columns()
    data = encode_container(columns, 10)
    row_count, decoded = decode_container(data)
    assert row_count == 10
    assert [c.name for c in decoded] == ["timestamp", "close", "symbol"]
    assert decode_container(data) == (row_count, columns)


def test_header_reports_v2():
    data = encode_container(make_columns(), 10)
    assert data[:4] == MAGIC
    assert data[4] == FORMAT_VERSION == 2


def test_empty_container_roundtrip():
    assert decode_container(encode_container([], 0)) == (0, [])


def test_bad_magic_rejected():
    data = bytearray(encode_container(make_columns(), 10))
    data[:4] = b"XXXX"
    with pytest.raises(ContainerError):
        decode_container(bytes(data))


def test_unsupported_version_rejected():
    data = bytearray(encode_container(make_columns(), 10))
    data[4] = 1
    with pytest.raises(UnsupportedContainerVersion):
        decode_container(bytes(data))


def test_truncated_header_rejected():
    data = encode_container(make_columns(), 10)
    with pytest.raises(TruncatedContainerError):
        decode_container(data[:10])


def test_truncated_payload_rejected():
    data = encode_container(make_columns(), 10)
    with pytest.raises(TruncatedContainerError):
        decode_container(data[:-8])


def test_missing_checksum_rejected():
    data = encode_container(make_columns(), 10)
    with pytest.raises(TruncatedContainerError):
        decode_container(data[:-4])


def test_checksum_mismatch_rejected():
    data = bytearray(encode_container(make_columns(), 10))
    data[-1] ^= 0xFF
    with pytest.raises(ContainerError):
        decode_container(bytes(data))


def test_trailing_bytes_rejected():
    data = encode_container(make_columns(), 10) + b"\x00"
    with pytest.raises(ContainerError):
        decode_container(data)


def test_unknown_encoder_tag_rejected():
    # Build a valid container then corrupt an encoder tag in the first column.
    data = bytearray(encode_container(make_columns(), 10))
    header_size = struct.calcsize("<4sBQI")
    name_len = data[header_size]
    tag_offset = header_size + 1 + name_len
    data[tag_offset + 1] = 200
    # checksum now also differs; either error is acceptable but it must be typed.
    with pytest.raises(ContainerError):
        decode_container(bytes(data))


def test_duplicate_column_name_rejected():
    col = Column("x", T_INT, ENCODERS["varint"].tag, ENCODERS["varint"].encode([1]))
    with pytest.raises(ContainerError):
        encode_container([col, col], 1)


def test_empty_name_rejected():
    col = Column("", T_INT, ENCODERS["varint"].tag, ENCODERS["varint"].encode([1]))
    with pytest.raises(ContainerError):
        encode_container([col], 1)


def test_file_roundtrip(tmp_path):
    path = tmp_path / "data.minc"
    columns = make_columns()
    write_container(columns, 10, path)
    assert read_container(path) == (10, columns)
