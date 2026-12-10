"""Turn vendor bars into contract ``BatchRecord`` dicts with deterministic IDs."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, time
from typing import Any

from market_intel_contracts import ids
from market_intel_contracts.versioning import SCHEMA_VERSION

from .sources import Bar

__all__ = ["bar_event_ts_us", "build_bar_batch_record", "validate_bar"]

_UTC = UTC
_OHLC_FIELDS = ("open", "high", "low", "close")


def bar_event_ts_us(day: date | datetime) -> int:
    if isinstance(day, datetime):
        day = day.date()
    moment = datetime.combine(day, time.min, tzinfo=_UTC)
    return int(moment.timestamp() * 1_000_000)


def _finite(value: object, *, positive: bool = False) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    if positive and number <= 0:
        return None
    if not positive and number < 0:
        return None
    return number


def validate_bar(bar: object) -> list[str]:
    """Return structural/value errors for a vendor ``Bar`` (empty if valid)."""
    if not isinstance(bar, Bar):
        return [f"expected Bar, got {type(bar).__name__}"]

    errors: list[str] = []
    if not isinstance(bar.symbol, str) or not bar.symbol.strip():
        errors.append("symbol must be a non-empty string")
    if not isinstance(bar.date, (date, datetime)):
        errors.append("date must be a datetime.date")
    if not isinstance(bar.interval, str) or not bar.interval.strip():
        errors.append("interval must be a non-empty string")

    prices: dict[str, float] = {}
    for field in _OHLC_FIELDS:
        value = _finite(getattr(bar, field), positive=True)
        if value is None:
            errors.append(f"{field} must be a finite positive number")
        else:
            prices[field] = value

    if _finite(bar.volume, positive=False) is None:
        errors.append("volume must be a finite non-negative number")

    if len(prices) == len(_OHLC_FIELDS) and prices["high"] < prices["low"]:
        errors.append("high must be >= low")
    return errors


def build_bar_batch_record(
    bar: Bar,
    *,
    run_id: str,
    batch_id: str,
    ingest_ts_us: int,
    source: str = "synthetic",
    seq: int = 0,
) -> dict[str, Any]:
    """Build one validated-shape ``BatchRecord`` for a daily bar.

    ``seq`` is stable for a daily bar (0), so re-running a backfill derives the
    same ``event_id`` and the Parquet writer collapses duplicates.
    """
    errors = validate_bar(bar)
    if errors:
        raise ValueError("invalid bar: " + "; ".join(errors))

    entity_id = ids.canonical_entity_id(bar.symbol)
    event_type = "BAR"
    event_ts = bar_event_ts_us(bar.date)
    event_id = ids.event_id(
        source=source,
        entity_id=entity_id,
        event_type=event_type,
        event_ts_us=event_ts,
        seq=seq,
    )
    return {
        "event_id": event_id,
        "entity_id": entity_id,
        "entity_type": "EQUITY",
        "event_type": event_type,
        "event_ts_us": event_ts,
        "ingest_ts_us": ingest_ts_us,
        "seq": seq,
        "source": source,
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "run_id": run_id,
        "payload": {
            "interval": bar.interval,
            "bar_start_ts_us": event_ts,
            "open": bar.open,
            "high": bar.high,
            "low": bar.low,
            "close": bar.close,
            "volume": bar.volume,
        },
    }
