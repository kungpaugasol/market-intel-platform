"""MINC container, format version 2.

Layout (little-endian, fixed-width fields)::

    magic       4 bytes   b"MINC"
    version     1 byte    container format version (2)
    row_count   8 bytes   number of rows per column
    ncols       4 bytes   number of columns
    column[]:             one descriptor per column, in payload order
        name_len    1 byte
        name        name_len bytes (UTF-8)
        type_tag    1 byte   see TYPE_TAGS
        enc_tag     1 byte   see encoders.ENCODERS_BY_TAG
        payload_len 4 bytes
    payload[]:            concatenated column payloads, same order as descriptors
    checksum    4 bytes   CRC32 of every preceding byte

Version 2 adds an explicit checksum and strict length validation. Every read is
checked against the header before it happens, so truncated or tampered input
fails with a typed :class:`ContainerError` instead of an ``assert`` or a bare
``IndexError``. Container tags are resolved through the explicit tag/version
registry in :mod:`market_intel_codec.encoders`.
"""

from __future__ import annotations

import io
import struct
import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from typing import BinaryIO

from .encoders import encoder_for_tag
from .errors import ContainerError, TruncatedContainerError, UnsupportedContainerVersion

MAGIC = b"MINC"
FORMAT_VERSION = 2
SUPPORTED_VERSIONS = frozenset({2})

# type tags (stable, append-only)
T_INT = 0
T_FLOAT = 1
T_STR = 2
T_BYTES = 3
TYPE_TAGS = {"int": T_INT, "float": T_FLOAT, "str": T_STR, "bytes": T_BYTES}
TYPE_NAMES = {tag: name for name, tag in TYPE_TAGS.items()}

MAX_COLUMNS = 1_000_000

_HEADER = struct.Struct("<4sBQI")
_COLUMN = struct.Struct("<BBBI")
_CHECKSUM = struct.Struct("<I")


@dataclass(frozen=True)
class Column:
    name: str
    type_tag: int
    enc_tag: int
    payload: bytes


def _encode(columns: Iterable[Column], row_count: int) -> bytes:
    if row_count < 0:
        raise ContainerError(f"row_count must be non-negative, got {row_count}")
    columns = list(columns)
    if len(columns) > MAX_COLUMNS:
        raise ContainerError(f"too many columns: {len(columns)}")

    descriptors = bytearray()
    payloads = bytearray()
    seen: set[str] = set()
    for column in columns:
        if not column.name:
            raise ContainerError("column name must be non-empty")
        if column.name in seen:
            raise ContainerError(f"duplicate column name {column.name!r}")
        seen.add(column.name)
        if column.type_tag not in TYPE_NAMES:
            raise ContainerError(f"unknown type tag {column.type_tag}")
        # Resolve through the registry so we never write a tag v2 cannot read.
        encoder_for_tag(column.enc_tag, format_version=FORMAT_VERSION)

        name = column.name.encode("utf-8")
        if len(name) > 0xFF:
            raise ContainerError(f"column name too long: {column.name!r}")
        payload = bytes(column.payload)
        if len(payload) > 0xFFFFFFFF:
            raise ContainerError(f"column payload too large: {column.name!r}")

        descriptors += _COLUMN.pack(len(name), column.type_tag, column.enc_tag, len(payload))
        descriptors += name
        payloads += payload

    body = bytearray()
    body += _HEADER.pack(MAGIC, FORMAT_VERSION, row_count, len(columns))
    body += descriptors
    body += payloads
    body += _CHECKSUM.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    return bytes(body)


def _read_exact(data: bytes, pos: int, size: int, what: str) -> tuple[bytes, int]:
    end = pos + size
    if end > len(data):
        raise TruncatedContainerError(
            f"container truncated while reading {what}: need {size} bytes at offset {pos}"
        )
    return data[pos:end], end


def _decode(data: bytes) -> tuple[int, list[Column]]:
    header, pos = _read_exact(data, 0, _HEADER.size, "header")
    magic, version, row_count, ncols = _HEADER.unpack(header)

    if magic != MAGIC:
        raise ContainerError(f"invalid magic {magic!r}; expected {MAGIC!r}")
    if version not in SUPPORTED_VERSIONS:
        raise UnsupportedContainerVersion(f"unsupported container version {version}")
    if ncols > MAX_COLUMNS:
        raise ContainerError(f"too many columns: {ncols}")

    descriptors: list[tuple[str, int, int, int]] = []
    seen: set[str] = set()
    for _ in range(ncols):
        raw, pos = _read_exact(data, pos, _COLUMN.size, "column descriptor")
        name_len, type_tag, enc_tag, payload_len = _COLUMN.unpack(raw)
        if name_len == 0:
            raise ContainerError("column name must be non-empty")
        raw_name, pos = _read_exact(data, pos, name_len, "column name")
        try:
            name = raw_name.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ContainerError("column name is not valid UTF-8") from exc
        if name in seen:
            raise ContainerError(f"duplicate column name {name!r}")
        seen.add(name)
        if type_tag not in TYPE_NAMES:
            raise ContainerError(f"unknown type tag {type_tag}")
        # Resolve the encoder up front; this also enforces the tag/version rule.
        encoder_for_tag(enc_tag, format_version=version)
        descriptors.append((name, type_tag, enc_tag, payload_len))

    total_payload = sum(item[3] for item in descriptors)
    remaining = len(data) - pos
    if remaining < total_payload + _CHECKSUM.size:
        raise TruncatedContainerError(
            "container truncated: declared payloads need "
            f"{total_payload + _CHECKSUM.size} bytes, only {remaining} remain"
        )
    if remaining > total_payload + _CHECKSUM.size:
        raise ContainerError(
            f"container has {remaining - total_payload - _CHECKSUM.size} trailing bytes"
        )

    checksum_pos = pos + total_payload
    columns: list[Column] = []
    for name, type_tag, enc_tag, payload_len in descriptors:
        payload, pos = _read_exact(data, pos, payload_len, f"payload for {name!r}")
        columns.append(Column(name, type_tag, enc_tag, payload))

    raw_checksum, _ = _read_exact(data, checksum_pos, _CHECKSUM.size, "checksum")
    (stored,) = _CHECKSUM.unpack(raw_checksum)
    computed = zlib.crc32(data[:checksum_pos]) & 0xFFFFFFFF
    if stored != computed:
        raise ContainerError(
            f"container checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
        )

    return row_count, columns


def encode_container(columns: Iterable[Column], row_count: int) -> bytes:
    """Serialize ``columns`` into container-v2 bytes."""
    return _encode(columns, row_count)


def decode_container(data: bytes) -> tuple[int, list[Column]]:
    """Parse container-v2 bytes into ``(row_count, columns)``."""
    return _decode(bytes(data))


def write_container(columns: Iterable[Column], row_count: int, out_path) -> None:
    with open(out_path, "wb") as f:
        f.write(encode_container(columns, row_count))


def read_container(path) -> tuple[int, list[Column]]:
    with open(path, "rb") as f:
        return decode_container(f.read())


def write_container_to_fileobj(columns: Iterable[Column], row_count: int, f: BinaryIO) -> None:
    f.write(encode_container(columns, row_count))


def read_container_from_fileobj(f: BinaryIO) -> tuple[int, list[Column]]:
    data = f.read()
    if isinstance(data, str):
        raise ContainerError("container file object must be opened in binary mode")
    return decode_container(data)


def encode_to_bytes(columns: Iterable[Column], row_count: int) -> bytes:
    """Alias for :func:`encode_container`."""
    return encode_container(columns, row_count)


def decode_from_bytes(data: bytes) -> tuple[int, list[Column]]:
    """Alias for :func:`decode_container`."""
    return decode_container(data)


def _encode_to_buffer(columns: Iterable[Column], row_count: int) -> io.BytesIO:
    return io.BytesIO(encode_container(columns, row_count))
