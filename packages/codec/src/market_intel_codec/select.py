"""Cost-based encoder selection.

Given a column of values, sample the front of it, run every applicable encoder,
and return the name of the one with the smallest output. The container stores
the chosen encoder tag so decode can dispatch by tag lookup.

Error handling is deliberate: an encoder that *reports* it cannot represent the
sample (via :class:`CodecError`) is skipped, but an unexpected exception is a bug
and propagates instead of being silently swallowed. If nothing can encode the
sample, :class:`SelectorError` is raised rather than guessing.
"""

from __future__ import annotations

import struct

from .encoders import ENC_NAMES, ENCODERS, EncoderSpec
from .errors import CodecError, SelectorError

SAMPLE_FRACTION = 0.10
SAMPLE_MIN = 1000
SAMPLE_MAX = 10_000


def _sample(values: list) -> list:
    n = len(values)
    k = max(SAMPLE_MIN, min(SAMPLE_MAX, int(n * SAMPLE_FRACTION)))
    return values[: min(k, n)]


def _try_encode(spec: EncoderSpec, sample: list) -> int | None:
    """Return encoded size, or ``None`` if the encoder rejects the sample."""
    if not spec.applies(sample):
        return None
    try:
        return len(spec.encode(sample))
    except (CodecError, struct.error):
        return None


def select_encoder(values: list) -> str:
    """Return the name of the cheapest applicable encoder for ``values``."""
    if not values:
        return "varint"  # arbitrary; empty columns encode to nothing

    sample = _sample(values)
    best_name: str | None = None
    best_size: int | None = None

    for name in ENC_NAMES:  # deterministic order
        spec = ENCODERS[name]
        size = _try_encode(spec, sample)
        if size is None:
            continue
        if best_size is None or size < best_size:
            best_size = size
            best_name = name

    if best_name is None:
        # varint is the universal fallback; if even it fails the input is invalid.
        try:
            ENCODERS["varint"].encode(sample)
        except Exception as exc:  # pragma: no cover - defensive
            raise SelectorError("no encoder could represent the column") from exc
        return "varint"
    return best_name
