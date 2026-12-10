"""Constructors for versioned, deterministic signal and opportunity records.

Both execution planes (batch and streaming) emit these plain-dict records. The
constructors derive the contract IDs themselves and deliberately keep
``computed_ts_us`` out of the identity so re-running the same window at a
different wall-clock time is idempotent.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from typing import Any

from .ids import opportunity_id, signal_id
from .schema import assert_valid
from .versioning import SCHEMA_VERSION

__all__ = [
    "DEFAULT_OPPORTUNITY_MODEL_VERSION",
    "DEFAULT_SIGNAL_MODEL_VERSION",
    "make_opportunity_event",
    "make_signal_event",
]

DEFAULT_SIGNAL_MODEL_VERSION = "signal-v1"
DEFAULT_OPPORTUNITY_MODEL_VERSION = "opportunity-v1"


def _positive_us(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive UTC epoch-microseconds int")
    return value


def _non_negative_us(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative UTC epoch-microseconds int")
    return value


def _finite(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be a finite number")
    return number


def _metadata(metadata: Mapping[str, str] | None) -> dict[str, str]:
    if metadata is None:
        return {}
    return {str(key): str(value) for key, value in metadata.items()}


def _string_list(values: Iterable[str] | None) -> list[str]:
    if values is None:
        return []
    return [str(value) for value in values]


def make_signal_event(
    *,
    entity_id: str,
    signal_type: str,
    value: float,
    confidence: float,
    window_start_ts_us: int,
    window_end_ts_us: int,
    model_version: str = DEFAULT_SIGNAL_MODEL_VERSION,
    computed_ts_us: int | None = None,
    watermark_us: int | None = None,
    upstream_event_ids: Iterable[str] | None = None,
    metadata: Mapping[str, str] | None = None,
    schema_version: str = SCHEMA_VERSION,
) -> dict[str, Any]:
    """Build a validated ``SignalEvent`` record.

    ``computed_ts_us`` defaults to ``window_end_ts_us`` so callers never have to
    inject a wall clock. It is not part of ``signal_id``.
    """
    _positive_us("window_start_ts_us", window_start_ts_us)
    _positive_us("window_end_ts_us", window_end_ts_us)
    if window_start_ts_us > window_end_ts_us:
        raise ValueError("window_start_ts_us must be <= window_end_ts_us")
    computed = window_end_ts_us if computed_ts_us is None else computed_ts_us
    _positive_us("computed_ts_us", computed)
    watermark = computed if watermark_us is None else watermark_us
    _non_negative_us("watermark_us", watermark)
    numeric_value = _finite("value", value)
    numeric_confidence = _finite("confidence", confidence)
    if not 0.0 <= numeric_confidence <= 1.0:
        raise ValueError("confidence must be within [0, 1]")

    record: dict[str, Any] = {
        "signal_id": signal_id(
            signal_type=signal_type,
            entity_id=entity_id,
            window_end_ts_us=window_end_ts_us,
            model_version=model_version,
        ),
        "entity_id": entity_id,
        "signal_type": signal_type,
        "value": numeric_value,
        "confidence": numeric_confidence,
        "window_start_ts_us": window_start_ts_us,
        "window_end_ts_us": window_end_ts_us,
        "computed_ts_us": computed,
        "watermark_us": watermark,
        "model_version": model_version,
        "upstream_event_ids": _string_list(upstream_event_ids),
        "schema_version": schema_version,
        "metadata": _metadata(metadata),
    }
    assert_valid("signal", record)
    return record


def make_opportunity_event(
    *,
    strategy: str,
    subject: str,
    ranking_score: float,
    horizon: str,
    signal_ids: Iterable[str],
    computed_ts_us: int,
    model_version: str = DEFAULT_OPPORTUNITY_MODEL_VERSION,
    window_start_ts_us: int | None = None,
    window_end_ts_us: int | None = None,
    watermark_us: int | None = None,
    rationale: str = "",
    metadata: Mapping[str, str] | None = None,
    schema_version: str = SCHEMA_VERSION,
) -> dict[str, Any]:
    """Build a validated ``OpportunityEvent`` record.

    ``computed_ts_us`` is required because it is a contract field, but it is
    intentionally excluded from ``opportunity_id``.
    """
    _positive_us("computed_ts_us", computed_ts_us)
    window_end = computed_ts_us if window_end_ts_us is None else window_end_ts_us
    window_start = window_end if window_start_ts_us is None else window_start_ts_us
    _positive_us("window_start_ts_us", window_start)
    _positive_us("window_end_ts_us", window_end)
    if window_start > window_end:
        raise ValueError("window_start_ts_us must be <= window_end_ts_us")
    watermark = window_end if watermark_us is None else watermark_us
    _non_negative_us("watermark_us", watermark)
    numeric_score = _finite("ranking_score", ranking_score)
    record: dict[str, Any] = {
        "opportunity_id": opportunity_id(
            strategy=strategy,
            subject=subject,
            horizon=horizon,
            model_version=model_version,
            computed_ts_us=computed_ts_us,
        ),
        "strategy": strategy,
        "subject": subject,
        "ranking_score": numeric_score,
        "horizon": horizon,
        "signal_ids": _string_list(signal_ids),
        "rationale": rationale,
        "computed_ts_us": computed_ts_us,
        "window_start_ts_us": window_start,
        "window_end_ts_us": window_end,
        "watermark_us": watermark,
        "model_version": model_version,
        "schema_version": schema_version,
        "metadata": _metadata(metadata),
    }
    assert_valid("opportunity", record)
    return record
