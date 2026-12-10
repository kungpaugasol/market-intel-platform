"""Deterministic entity/event/signal/opportunity identifiers.

All identifiers are the first 32 hex characters of a SHA-256 over a
domain-separated, length-prefixed encoding of their inputs. Determinism and
unambiguity matter: the same logical record must always map to the same ID, and
field boundaries must never be ambiguous (hence length prefixes).
"""

from __future__ import annotations

import hashlib
from typing import Final

ID_HEX_LEN: Final = 32
_HEX_CHARS: Final = frozenset("0123456789abcdef")
_SEP: Final = b"\x00"


def _digest(domain: str, *parts: object) -> str:
    if not domain:
        raise ValueError("domain must be a non-empty string")
    hasher = hashlib.sha256()
    hasher.update(domain.encode("utf-8"))
    hasher.update(_SEP)
    for part in parts:
        encoded = str(part).encode("utf-8")
        hasher.update(len(encoded).to_bytes(4, "big"))
        hasher.update(encoded)
    return hasher.hexdigest()[:ID_HEX_LEN]


def _require_str(name: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value.strip()


def _require_us(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive UTC epoch-microseconds int")
    return value


def _require_non_negative_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative int")
    return value


def canonical_entity_id(symbol: str, venue: str | None = None) -> str:
    """Return a canonical entity id, e.g. ``AAPL`` or ``XNAS:AAPL``."""
    normalized = _require_str("symbol", symbol).upper()
    if any(ch.isspace() for ch in normalized):
        raise ValueError("symbol must not contain whitespace")
    if venue is None:
        return normalized
    normalized_venue = _require_str("venue", venue).upper()
    if any(ch.isspace() for ch in normalized_venue):
        raise ValueError("venue must not contain whitespace")
    return f"{normalized_venue}:{normalized}"


def event_id(
    *,
    source: str,
    entity_id: str,
    event_type: str,
    event_ts_us: int,
    seq: int,
) -> str:
    """Deterministic id for a ``MarketEvent`` / ``BatchRecord``."""
    return _digest(
        "market_event.v1",
        _require_str("source", source),
        _require_str("entity_id", entity_id),
        _require_str("event_type", event_type).upper(),
        _require_us("event_ts_us", event_ts_us),
        _require_non_negative_int("seq", seq),
    )


def dedup_key(
    *,
    source: str,
    entity_id: str,
    event_type: str,
    event_ts_us: int,
    seq: int,
) -> str:
    """Alias of :func:`event_id`; the id *is* the deduplication key."""
    return event_id(
        source=source,
        entity_id=entity_id,
        event_type=event_type,
        event_ts_us=event_ts_us,
        seq=seq,
    )


def signal_id(
    *,
    signal_type: str,
    entity_id: str,
    window_end_ts_us: int,
    model_version: str,
) -> str:
    """Deterministic id for a ``SignalEvent``."""
    return _digest(
        "signal_event.v1",
        _require_str("signal_type", signal_type),
        _require_str("entity_id", entity_id),
        _require_us("window_end_ts_us", window_end_ts_us),
        _require_str("model_version", model_version),
    )


def opportunity_id(
    *,
    strategy: str,
    subject: str,
    horizon: str,
    model_version: str,
    computed_ts_us: int | None = None,
) -> str:
    """Deterministic id for an ``OpportunityEvent``.

    ``computed_ts_us`` is wall-clock metadata and is intentionally **not** part
    of the identity. It stays an optional, validated keyword for call-site
    compatibility with Stage 1/2 vectors. The domain is bumped to ``v2`` because
    the Stage 3 derivation changed the underlying byte stream.
    """
    if computed_ts_us is not None:
        _require_us("computed_ts_us", computed_ts_us)
    return _digest(
        "opportunity_event.v2",
        _require_str("strategy", strategy),
        _require_str("subject", subject),
        _require_str("horizon", horizon),
        _require_str("model_version", model_version),
    )
