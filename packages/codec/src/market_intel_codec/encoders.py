"""Pure encoder function pairs: ``encode(values) -> bytes`` / ``decode(bytes, count)``.

Every encoder follows the same contract:

  - ``encode`` takes a list of values (int, float, or str).
  - ``decode`` takes the byte payload and the count of values to produce.
  - ``decode(encode(values), len(values)) == values`` (bit-exact for floats).

The container stores the encoder *tag* per column, so decode is dispatched by
looking the tag up in the explicit :data:`ENCODERS_BY_TAG` registry. No encoder
knows about any other encoder, and no encoder knows about the container format.

Registry entries carry the format version that introduced them. A decoder never
silently guesses a tag: unknown tags raise :class:`ContainerError` and tags that
post-date the container version are rejected.
"""

from __future__ import annotations

import struct
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from .bitio import BitReader, BitWriter
from .errors import ContainerError, EncodingError

# ---------------------------------------------------------------------------
# varint LEB128 with zigzag. The fallback for any integer column.
# ---------------------------------------------------------------------------


def _zigzag(v: int) -> int:
    return (v << 1) ^ (v >> 63) if v < 0 else (v << 1)


def encode_varint(values: list[int]) -> bytes:
    out = bytearray()
    for v in values:
        if not isinstance(v, int) or isinstance(v, bool):
            raise EncodingError(f"varint expects ints, got {type(v).__name__}")
        z = _zigzag(v)
        while True:
            b = z & 0x7F
            z >>= 7
            if z:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
    return bytes(out)


def decode_varint(data: bytes, count: int) -> list[int]:
    out: list[int] = []
    i = 0
    for _ in range(count):
        shift = 0
        z = 0
        while True:
            if i >= len(data):
                raise ContainerError("varint payload truncated")
            b = data[i]
            i += 1
            z |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        v = (z >> 1) ^ -(z & 1)  # un-zigzag
        out.append(v)
    return out


# ---------------------------------------------------------------------------
# delta-of-delta for evenly-spaced integer sequences (timestamps, counters).
# ---------------------------------------------------------------------------


def encode_dod(values: list[int]) -> bytes:
    """Encode a monotonic integer sequence via second differences.

    Layout (all bit-packed, MSB-first within each field):
      6 bits: bit-width of the first delta-of-delta
      N bits: the first dod value (zigzag, bit-width N)
      ... repeated for each subsequent dod
    """
    if len(values) < 2:
        return encode_varint(values)

    deltas = [values[0]]
    for i in range(1, len(values)):
        deltas.append(values[i] - values[i - 1])

    dods = [deltas[0], deltas[1]]
    for i in range(2, len(deltas)):
        dods.append(deltas[i] - deltas[i - 1])

    w = BitWriter()
    for d in dods:
        z = _zigzag(d)
        nbits = max(1, z.bit_length())
        if nbits > 63:
            raise EncodingError(f"dod value {d} too large for a 6-bit length field")
        w.write_bits(nbits, 6)
        w.write_bits(z, nbits)
    return w.bytes()


def decode_dod(data: bytes, count: int) -> list[int]:
    if count < 2:
        return decode_varint(data, count)

    r = BitReader(data)
    dods = []
    for _ in range(count):
        nbits = r.read_bits(6)
        z = r.read_bits(nbits)
        d = (z >> 1) ^ -(z & 1)
        dods.append(d)

    deltas = [dods[0], dods[1]]
    for i in range(2, len(dods)):
        deltas.append(deltas[i - 1] + dods[i])

    ts = [deltas[0]]
    for i in range(1, len(deltas)):
        ts.append(ts[i - 1] + deltas[i])
    return ts


# ---------------------------------------------------------------------------
# gorilla XOR for slowly-changing float sequences.
# ---------------------------------------------------------------------------


def _f2i(x: float) -> int:
    return struct.unpack("<Q", struct.pack("<d", x))[0]


def _i2f(x: int) -> float:
    return struct.unpack("<d", struct.pack("<Q", x))[0]


def encode_gorilla(values: list[float]) -> bytes:
    w = BitWriter()
    if not values:
        return w.bytes()

    prev = _f2i(values[0])
    w.write_bits(prev, 64)

    prev_leading = 64
    prev_trailing = 0

    for v in values[1:]:
        cur = _f2i(v)
        xor = cur ^ prev
        if xor == 0:
            w.write_bit(0)
        else:
            w.write_bit(1)
            leading = 64 - xor.bit_length()
            trailing = (xor & -xor).bit_length() - 1
            if leading >= prev_leading and trailing >= prev_trailing:
                # reuse previous window
                w.write_bit(0)
                meaningful = 64 - prev_leading - prev_trailing
                w.write_bits(xor >> prev_trailing, meaningful)
            else:
                w.write_bit(1)
                meaningful = 64 - leading - trailing
                w.write_bits(leading, 6)
                w.write_bits(meaningful, 6)
                w.write_bits(xor >> trailing, meaningful)
                prev_leading = leading
                prev_trailing = trailing
        prev = cur

    return w.bytes()


def decode_gorilla(data: bytes, count: int) -> list[float]:
    r = BitReader(data)
    out: list[float] = []
    if count == 0:
        return out

    prev = r.read_bits(64)
    out.append(_i2f(prev))

    prev_leading = 64
    prev_trailing = 0

    for _ in range(1, count):
        if r.read_bit() == 0:
            cur = prev
        else:
            if r.read_bit() == 0:
                meaningful = 64 - prev_leading - prev_trailing
                xor = r.read_bits(meaningful) << prev_trailing
            else:
                leading = r.read_bits(6)
                meaningful = r.read_bits(6)
                trailing = 64 - leading - meaningful
                xor = r.read_bits(meaningful) << trailing
                prev_leading = leading
                prev_trailing = trailing
            cur = prev ^ xor
        out.append(_i2f(cur))
        prev = cur

    return out


# ---------------------------------------------------------------------------
# dictionary for low cardinality string columns (symbols, exchanges, etc.)
# ---------------------------------------------------------------------------


def encode_dict(values: list[str]) -> bytes:
    vocab: dict[str, int] = {}
    codes: list[int] = []
    for v in values:
        if not isinstance(v, str):
            raise EncodingError(f"dict expects str, got {type(v).__name__}")
        if v not in vocab:
            vocab[v] = len(vocab)
        codes.append(vocab[v])

    out = bytearray()
    out += struct.pack("<I", len(vocab))
    # stable order: insertion order (``vocab`` values) is deterministic for a
    # given input sequence, and sorting by code keeps it reproducible.
    for s in sorted(vocab, key=lambda value: vocab[value]):
        b = s.encode()
        if len(b) > 0xFFFF:
            raise EncodingError("dictionary entry exceeds 65535 bytes")
        out += struct.pack("<H", len(b))
        out += b
    out += encode_varint(codes)
    return bytes(out)


def decode_dict(data: bytes, count: int) -> list[str]:
    if len(data) < 4:
        raise ContainerError("dict payload truncated before vocabulary length")
    n = struct.unpack("<I", data[:4])[0]
    pos = 4
    vocab = []
    for _ in range(n):
        if pos + 2 > len(data):
            raise ContainerError("dict payload truncated in entry length")
        length = struct.unpack("<H", data[pos : pos + 2])[0]
        pos += 2
        if pos + length > len(data):
            raise ContainerError("dict payload truncated in entry body")
        vocab.append(data[pos : pos + length].decode())
        pos += length
    codes = decode_varint(data[pos:], count)
    try:
        return [vocab[c] for c in codes]
    except IndexError as exc:
        raise ContainerError("dict code references missing vocabulary entry") from exc


def _is_int_col(values: Iterable) -> bool:
    return all(isinstance(v, int) and not isinstance(v, bool) for v in list(values)[:64])


def _is_float_col(values: Iterable) -> bool:
    head = list(values)[:64]
    if not head:
        return True
    return all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in head)


def _is_str_col(values: Iterable) -> bool:
    return all(isinstance(v, str) for v in list(values)[:64])


@dataclass(frozen=True)
class EncoderSpec:
    """One encoder and the metadata needed to dispatch it by tag."""

    tag: int
    name: str
    encode: Callable[..., bytes]
    decode: Callable[..., list]
    applies: Callable[[Iterable], bool]
    min_format_version: int = 2


# Tags are explicit and stable forever. Never renumber them; append new ones.
ENC_NAMES: list[str] = ["dod", "gorilla", "dict", "varint"]
ENCODERS: dict[str, EncoderSpec] = {
    "dod": EncoderSpec(0, "dod", encode_dod, decode_dod, _is_int_col),
    "gorilla": EncoderSpec(1, "gorilla", encode_gorilla, decode_gorilla, _is_float_col),
    "dict": EncoderSpec(2, "dict", encode_dict, decode_dict, _is_str_col),
    "varint": EncoderSpec(3, "varint", encode_varint, decode_varint, lambda vs: True),
}
ENCODERS_BY_TAG: dict[int, EncoderSpec] = {spec.tag: spec for spec in ENCODERS.values()}

if set(ENC_NAMES) != set(ENCODERS):
    raise RuntimeError("ENC_NAMES and ENCODERS are out of sync")
if len(ENCODERS_BY_TAG) != len(ENCODERS):
    raise RuntimeError("encoder tags must be unique")


def encoder_for_tag(tag: int, *, format_version: int) -> EncoderSpec:
    """Return the encoder registered for ``tag`` or raise ``ContainerError``."""
    spec = ENCODERS_BY_TAG.get(tag)
    if spec is None:
        raise ContainerError(f"unknown encoder tag {tag}")
    if spec.min_format_version > format_version:
        raise ContainerError(
            f"encoder tag {tag} requires format version >= {spec.min_format_version}"
        )
    return spec
