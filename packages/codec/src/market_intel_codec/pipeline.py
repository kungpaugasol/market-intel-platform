"""Registry-driven OHLCV pipeline on top of the container-v2 format.

Every column goes through :func:`select_encoder`, which samples the column and
picks the cheapest applicable encoder. The chosen encoder tag is stored in the
container header, so decode dispatches by tag lookup.

Schema-specific handling: volume is stored as scaled integers (x1e8) so delta
encoders can operate on it, then scaled back on decode.
"""

from __future__ import annotations

from .container import (
    T_FLOAT,
    T_INT,
    T_STR,
    Column,
    decode_container,
    encode_container,
)
from .encoders import ENCODERS, ENCODERS_BY_TAG
from .errors import EncodingError
from .select import select_encoder

_SCHEMA_TYPES = {
    "timestamp": T_INT,
    "open": T_FLOAT,
    "high": T_FLOAT,
    "low": T_FLOAT,
    "close": T_FLOAT,
    "volume": T_FLOAT,  # declared float; encoded as scaled int internally
    "symbol": T_STR,
}

_CORE_COLUMNS = ("timestamp", "open", "high", "low", "close")


def _column(name: str, type_tag: int, values: list) -> Column:
    enc_name = select_encoder(values)
    enc_tag = ENCODERS[enc_name].tag
    payload = ENCODERS[enc_name].encode(values)
    return Column(name, type_tag, enc_tag, payload)


def _scaled_volume(rows: list[dict]) -> list[int]:
    """Volume x 1e8 as ints, so delta/varint encoders can operate on it."""
    return [int(round(r["volume"] * 1e8)) for r in rows]


def encode_ohlcv(rows: list[dict], symbols: list[str] | None = None) -> bytes:
    if not rows:
        raise EncodingError("no rows")

    n = len(rows)
    missing = [name for name in _CORE_COLUMNS if any(name not in row for row in rows)]
    if missing:
        raise EncodingError(f"missing OHLCV columns: {', '.join(missing)}")

    columns: list[Column] = []
    for name in _CORE_COLUMNS:
        values = [r[name] for r in rows]
        columns.append(_column(name, _SCHEMA_TYPES[name], values))

    vol_int = _scaled_volume(rows)
    columns.append(_column("volume", T_INT, vol_int))

    if symbols is not None:
        if len(symbols) != n:
            raise EncodingError(f"symbols length {len(symbols)} != row count {n}")
        columns.append(_column("symbol", T_STR, symbols))

    return encode_container(columns, n)


def decode_ohlcv(data: bytes) -> tuple[int, dict[str, list]]:
    row_count, columns = decode_container(data)

    out: dict[str, list] = {}
    for column in columns:
        spec = ENCODERS_BY_TAG[column.enc_tag]
        out[column.name] = spec.decode(column.payload, row_count)

    # Undo the volume scale used at encode time.
    if "volume" in out:
        out["volume"] = [v / 1e8 for v in out["volume"]]

    return row_count, out
