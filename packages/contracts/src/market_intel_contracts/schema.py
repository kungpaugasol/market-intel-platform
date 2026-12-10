"""Schema rules shared by streaming and batch paths.

These validators are intentionally dependency-free and operate on plain dicts
(the shape a protobuf message deserializes to). They encode the platform-wide
invariants: UTC microsecond timestamps, canonical IDs, schema versioning, and
event-type specific payload requirements.

Scope: this package models wire data only. Serialization/codecs live in
``packages/codec`` and storage/partitioning/state live in the serving and
ingestion layers; neither is modeled here.
"""

from __future__ import annotations

import math
from typing import Any, TypeGuard

from .ids import ID_HEX_LEN, event_id, opportunity_id, signal_id
from .versioning import is_compatible, validate_schema_version

ENTITY_TYPES = frozenset({"EQUITY", "CRYPTO", "FX", "INDEX", "FUTURE"})
EVENT_TYPES = frozenset({"TRADE", "QUOTE", "BAR"})

MARKET_EVENT_FIELDS = (
    "event_id",
    "entity_id",
    "entity_type",
    "event_type",
    "event_ts_us",
    "ingest_ts_us",
    "seq",
    "source",
    "schema_version",
    "payload",
)
SIGNAL_EVENT_FIELDS = (
    "signal_id",
    "entity_id",
    "signal_type",
    "value",
    "confidence",
    "window_start_ts_us",
    "window_end_ts_us",
    "computed_ts_us",
    "model_version",
    "schema_version",
)
OPPORTUNITY_EVENT_FIELDS = (
    "opportunity_id",
    "strategy",
    "subject",
    "ranking_score",
    "horizon",
    "computed_ts_us",
    "model_version",
    "schema_version",
)
BATCH_RECORD_FIELDS = MARKET_EVENT_FIELDS + ("batch_id", "run_id")


def _is_hex_id(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == ID_HEX_LEN
        and all(ch in "0123456789abcdef" for ch in value)
    )


def _is_number(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float))


def _is_utc_us(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _is_non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _check_required(record: dict[str, Any], fields: tuple[str, ...], errors: list[str]) -> None:
    for name in fields:
        if name not in record or record[name] is None:
            errors.append(f"missing required field: {name}")


def _check_utc_us(record: dict[str, Any], names: tuple[str, ...], errors: list[str]) -> None:
    for name in names:
        if name in record and not _is_utc_us(record[name]):
            errors.append(f"{name} must be a positive UTC epoch-microseconds int")


def _check_watermark(record: dict[str, Any], errors: list[str]) -> None:
    name = "watermark_us"
    if name in record and not _is_non_negative_int(record[name]):
        errors.append(f"{name} must be a non-negative UTC epoch-microseconds int")


def _check_metadata(record: dict[str, Any], errors: list[str]) -> None:
    metadata = record.get("metadata")
    if metadata is None:
        return
    if not isinstance(metadata, dict):
        errors.append("metadata must be an object")
        return
    for key, value in metadata.items():
        if not isinstance(key, str) or not isinstance(value, str):
            errors.append("metadata keys and values must be strings")
            break


def _check_str_list(record: dict[str, Any], name: str, errors: list[str]) -> None:
    values = record.get(name)
    if values is None:
        return
    if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
        errors.append(f"{name} must be a list of strings")


def _check_schema_version(record: dict[str, Any], errors: list[str]) -> None:
    version = record.get("schema_version")
    if version is None:
        return
    try:
        validate_schema_version(version)
        if not is_compatible(version, version):
            errors.append(f"schema_version {version!r} is not self-compatible")
    except ValueError as exc:
        errors.append(str(exc))


def _validate_payload(event_type: str, payload: dict[str, Any], errors: list[str]) -> None:
    if not isinstance(payload, dict):
        errors.append("payload must be an object")
        return
    if event_type == "TRADE":
        if not _is_number(payload.get("price")) or payload["price"] <= 0:
            errors.append("trade price must be a positive number")
        if not _is_non_negative_int(payload.get("quantity")):
            errors.append("trade quantity must be a non-negative int")
    elif event_type == "QUOTE":
        for side in ("bid_price", "ask_price"):
            if not _is_number(payload.get(side)) or payload[side] <= 0:
                errors.append(f"quote {side} must be a positive number")
        if (
            _is_number(payload.get("bid_price"))
            and _is_number(payload.get("ask_price"))
            and payload["ask_price"] < payload["bid_price"]
        ):
            errors.append("quote ask_price must be >= bid_price")
    elif event_type == "BAR":
        if not isinstance(payload.get("interval"), str) or not payload["interval"]:
            errors.append("bar interval must be a non-empty string")
        if not _is_utc_us(payload.get("bar_start_ts_us")):
            errors.append("bar_start_ts_us must be a positive UTC epoch-microseconds int")
        for field in ("open", "high", "low", "close", "volume"):
            if not _is_number(payload.get(field)):
                errors.append(f"bar {field} must be a number")
            elif field != "volume" and payload[field] <= 0:
                errors.append(f"bar {field} must be positive")


def validate_market_event(record: dict[str, Any], *, verify_id: bool = True) -> list[str]:
    """Return a list of rule violations for a ``MarketEvent`` (empty if valid)."""
    errors: list[str] = []
    _check_required(record, MARKET_EVENT_FIELDS, errors)
    _check_utc_us(record, ("event_ts_us", "ingest_ts_us"), errors)
    _check_schema_version(record, errors)

    entity_type = record.get("entity_type")
    if entity_type is not None and entity_type not in ENTITY_TYPES:
        errors.append(f"unknown entity_type {entity_type!r}")
    event_type = record.get("event_type")
    if event_type is not None and event_type not in EVENT_TYPES:
        errors.append(f"unknown event_type {event_type!r}")

    if "seq" in record and not _is_non_negative_int(record["seq"]):
        errors.append("seq must be a non-negative int")
    if "event_id" in record and not _is_hex_id(record["event_id"]):
        errors.append("event_id must be 32 lowercase hex chars")

    if event_type in EVENT_TYPES and isinstance(record.get("payload"), dict):
        _validate_payload(event_type, record["payload"], errors)

    if verify_id and _is_hex_id(record.get("event_id")):
        try:
            expected = event_id(
                source=record["source"],
                entity_id=record["entity_id"],
                event_type=record["event_type"],
                event_ts_us=record["event_ts_us"],
                seq=record["seq"],
            )
        except (KeyError, ValueError):
            expected = None
        if expected is not None and expected != record["event_id"]:
            errors.append("event_id does not match deterministic derivation")
    return errors


def validate_signal_event(record: dict[str, Any], *, verify_id: bool = True) -> list[str]:
    """Return a list of rule violations for a ``SignalEvent`` (empty if valid)."""
    errors: list[str] = []
    _check_required(record, SIGNAL_EVENT_FIELDS, errors)
    _check_utc_us(
        record,
        ("window_start_ts_us", "window_end_ts_us", "computed_ts_us"),
        errors,
    )
    _check_watermark(record, errors)
    _check_schema_version(record, errors)

    value = record.get("value")
    if value is not None and (not _is_number(value) or not math.isfinite(float(value))):
        errors.append("value must be a finite number")
    confidence = record.get("confidence")
    if confidence is not None and (
        not _is_number(confidence) or not 0.0 <= float(confidence) <= 1.0
    ):
        errors.append("confidence must be within [0, 1]")

    start = record.get("window_start_ts_us")
    end = record.get("window_end_ts_us")
    if _is_utc_us(start) and _is_utc_us(end) and start > end:
        errors.append("window_start_ts_us must be <= window_end_ts_us")

    _check_str_list(record, "upstream_event_ids", errors)
    _check_metadata(record, errors)

    if "signal_id" in record and not _is_hex_id(record["signal_id"]):
        errors.append("signal_id must be 32 lowercase hex chars")
    if verify_id and _is_hex_id(record.get("signal_id")):
        try:
            expected = signal_id(
                signal_type=record["signal_type"],
                entity_id=record["entity_id"],
                window_end_ts_us=record["window_end_ts_us"],
                model_version=record["model_version"],
            )
        except (KeyError, ValueError):
            expected = None
        if expected is not None and expected != record["signal_id"]:
            errors.append("signal_id does not match deterministic derivation")
    return errors


def validate_opportunity_event(record: dict[str, Any], *, verify_id: bool = True) -> list[str]:
    """Return a list of rule violations for an ``OpportunityEvent``."""
    errors: list[str] = []
    _check_required(record, OPPORTUNITY_EVENT_FIELDS, errors)
    _check_utc_us(
        record,
        (
            "computed_ts_us",
            "window_start_ts_us",
            "window_end_ts_us",
        ),
        errors,
    )
    _check_watermark(record, errors)
    _check_schema_version(record, errors)

    start = record.get("window_start_ts_us")
    end = record.get("window_end_ts_us")
    if _is_utc_us(start) and _is_utc_us(end) and start > end:
        errors.append("window_start_ts_us must be <= window_end_ts_us")

    score = record.get("ranking_score")
    if score is not None and (not _is_number(score) or not math.isfinite(float(score))):
        errors.append("ranking_score must be a finite number")

    _check_str_list(record, "signal_ids", errors)
    _check_metadata(record, errors)
    rationale = record.get("rationale")
    if rationale is not None and not isinstance(rationale, str):
        errors.append("rationale must be a string")

    if "opportunity_id" in record and not _is_hex_id(record["opportunity_id"]):
        errors.append("opportunity_id must be 32 lowercase hex chars")
    if verify_id and _is_hex_id(record.get("opportunity_id")):
        try:
            expected = opportunity_id(
                strategy=record["strategy"],
                subject=record["subject"],
                horizon=record["horizon"],
                computed_ts_us=record["computed_ts_us"],
                model_version=record["model_version"],
            )
        except (KeyError, ValueError):
            expected = None
        if expected is not None and expected != record["opportunity_id"]:
            errors.append("opportunity_id does not match deterministic derivation")
    return errors


def validate_batch_record(record: dict[str, Any], *, verify_id: bool = True) -> list[str]:
    """Return a list of rule violations for a ``BatchRecord``.

    Storage-level details (partition keys, file layout, codecs) are intentionally
    not part of the contract and are not validated here.
    """
    errors = validate_market_event(record, verify_id=verify_id)
    for name in ("batch_id", "run_id"):
        if not isinstance(record.get(name), str) or not record[name]:
            errors.append(f"{name} must be a non-empty string")
    return errors


_VALIDATORS = {
    "market": validate_market_event,
    "signal": validate_signal_event,
    "opportunity": validate_opportunity_event,
    "batch": validate_batch_record,
}


def validate(kind: str, record: dict[str, Any], *, verify_id: bool = True) -> list[str]:
    """Validate ``record`` against the named contract and return violations."""
    try:
        validator = _VALIDATORS[kind]
    except KeyError as exc:
        raise ValueError(f"unknown contract kind {kind!r}") from exc
    return validator(record, verify_id=verify_id)


def assert_valid(kind: str, record: dict[str, Any], *, verify_id: bool = True) -> None:
    """Raise ``ValueError`` with all violations if ``record`` is invalid."""
    errors = validate(kind, record, verify_id=verify_id)
    if errors:
        raise ValueError(f"invalid {kind} record: " + "; ".join(errors))
