"""Columnar market-data codecs (MINC container).

The MINC container (format v2) and bit-packing encoders live here, kept separate
from ``packages/contracts`` so serialization implementation can evolve
independently of the canonical schemas.
"""

from .container import (
    FORMAT_VERSION,
    MAGIC,
    Column,
    decode_container,
    encode_container,
    read_container,
    read_container_from_fileobj,
    write_container,
    write_container_to_fileobj,
)
from .encoders import ENC_NAMES, ENCODERS, ENCODERS_BY_TAG, EncoderSpec
from .errors import (
    CodecError,
    ContainerError,
    EncodingError,
    SelectorError,
    TruncatedContainerError,
    UnsupportedContainerVersion,
)
from .pipeline import decode_ohlcv, encode_ohlcv
from .select import select_encoder

__all__ = [
    "ENC_NAMES",
    "ENCODERS",
    "ENCODERS_BY_TAG",
    "FORMAT_VERSION",
    "MAGIC",
    "CodecError",
    "Column",
    "ContainerError",
    "EncoderSpec",
    "EncodingError",
    "SelectorError",
    "TruncatedContainerError",
    "UnsupportedContainerVersion",
    "decode_container",
    "decode_ohlcv",
    "encode_container",
    "encode_ohlcv",
    "read_container",
    "read_container_from_fileobj",
    "select_encoder",
    "write_container",
    "write_container_to_fileobj",
]

__version__ = "0.2.0"
