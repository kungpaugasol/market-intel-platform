"""Deterministic signal and opportunity models.

Both the batch and streaming runners call :func:`compute_pipeline`; the only
difference is how records arrive. Ordering keys, window bounds, confidence, and
ranking are all derived from data (never from the wall clock), and the contract
constructors own ID derivation.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from market_intel_contracts.models import (
    DEFAULT_OPPORTUNITY_MODEL_VERSION,
    DEFAULT_SIGNAL_MODEL_VERSION,
    make_opportunity_event,
    make_signal_event,
)

from .quant.operators import cross_sectional_rank
from .quant.spec import QuantSpec
from .quant.windows import window_bounds

__all__ = [
    "OpportunitySpec",
    "SignalSpec",
    "compute_opportunities",
    "compute_pipeline",
    "compute_signals",
    "partition_by_watermark",
    "prepare_records",
]

Record = Mapping[str, Any]
_TIME_FIELDS = ("event_ts_us", "timestamp", "bar_start_ts_us")


def _event_ts(record: Record) -> int:
    for field in _TIME_FIELDS:
        value = record.get(field)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    payload = record.get("payload")
    if isinstance(payload, Mapping):
        value = payload.get("bar_start_ts_us")
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    raise ValueError(f"record has no event timestamp: {record!r}")


def _raw_field(record: Record, field: str) -> Any:
    value = record.get(field)
    if value is None:
        payload = record.get("payload")
        if isinstance(payload, Mapping):
            value = payload.get(field)
    return value


def _has_numeric_field(record: Record, field: str) -> bool:
    value = _raw_field(record, field)
    return not isinstance(value, bool) and isinstance(value, (int, float))


def _field_value(record: Record, field: str) -> float:
    value = _raw_field(record, field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"record has no numeric field {field!r}: {record!r}")
    return float(value)


def _event_id(record: Record) -> str:
    value = record.get("event_id")
    if isinstance(value, str) and value:
        return value
    return f"{record.get('entity_id')}|{_event_ts(record)}|{record.get('seq', 0)}"


def _order_key(record: Record) -> tuple[int, int, str]:
    seq = record.get("seq", 0)
    if isinstance(seq, bool) or not isinstance(seq, int):
        seq = 0
    return (_event_ts(record), seq, _event_id(record))


def prepare_records(records: Iterable[Record]) -> list[Record]:
    """Deduplicate by deterministic id and return the canonical order."""
    ordered = sorted(records, key=lambda record: (_event_ts(record), _event_id(record)))
    by_id: dict[str, Record] = {}
    for record in ordered:
        key = _event_id(record)
        previous = by_id.get(key)
        if previous is None or (
            int(record.get("ingest_ts_us", 0)) >= int(previous.get("ingest_ts_us", 0))
        ):
            by_id[key] = record
    return sorted(by_id.values(), key=_order_key)


def partition_by_watermark(
    records: Iterable[Record], watermark_us: int
) -> tuple[list[Record], list[Record]]:
    """Split records into ``(ready, late)`` using ``event_ts_us >= watermark``."""
    if isinstance(watermark_us, bool) or not isinstance(watermark_us, int) or watermark_us < 0:
        raise ValueError("watermark_us must be a non-negative int")
    ready: list[Record] = []
    late: list[Record] = []
    for record in prepare_records(records):
        (ready if _event_ts(record) >= watermark_us else late).append(record)
    return ready, late


@dataclass(frozen=True)
class SignalSpec:
    signal_type: str
    operator: QuantSpec
    model_version: str = DEFAULT_SIGNAL_MODEL_VERSION
    horizon: str = "1d"

    def __post_init__(self) -> None:
        if not self.signal_type:
            raise ValueError("signal_type must be non-empty")
        if not self.model_version:
            raise ValueError("model_version must be non-empty")


@dataclass(frozen=True)
class OpportunitySpec:
    strategy: str
    signal_types: tuple[str, ...]
    horizon: str = "1d"
    model_version: str = DEFAULT_OPPORTUNITY_MODEL_VERSION
    ascending: bool = False

    def __post_init__(self) -> None:
        if not self.strategy:
            raise ValueError("strategy must be non-empty")
        if not self.signal_types:
            raise ValueError("signal_types must be non-empty")


def _group_by_entity(records: Sequence[Record]) -> dict[str, list[Record]]:
    grouped: dict[str, list[Record]] = {}
    for record in records:
        entity = record.get("entity_id")
        if not isinstance(entity, str) or not entity:
            raise ValueError(f"record has no entity_id: {record!r}")
        grouped.setdefault(entity, []).append(record)
    for entity in grouped:
        grouped[entity].sort(key=_order_key)
    return grouped


def _metadata(spec: SignalSpec, observations: int) -> dict[str, str]:
    operator = spec.operator
    return {
        "operator": operator.kind,
        "window": str(operator.window),
        "field": operator.field,
        "secondary_field": operator.secondary_field or "",
        "annualization": repr(operator.annualization),
        "aggregate": operator.aggregate if operator.kind == "aggregate" else "",
        "observations": str(observations),
    }


def compute_signals(
    records: Iterable[Record],
    specs: Sequence[SignalSpec],
    *,
    watermark_us: int | None = None,
) -> list[dict[str, Any]]:
    """Compute one signal per operator per eligible record."""
    prepared = prepare_records(records)
    if watermark_us is not None:
        prepared = [record for record in prepared if _event_ts(record) >= watermark_us]
    grouped = _group_by_entity(prepared)

    signals: list[dict[str, Any]] = []
    for entity in sorted(grouped):
        entity_records = grouped[entity]
        for spec in specs:
            operator = spec.operator
            usable = [
                record
                for record in entity_records
                if _has_numeric_field(record, operator.field)
                and (
                    operator.secondary_field is None
                    or _has_numeric_field(record, operator.secondary_field)
                )
            ]
            if not usable:
                continue
            values = [_field_value(record, operator.field) for record in usable]
            secondary = (
                [_field_value(record, operator.secondary_field) for record in usable]
                if operator.secondary_field
                else None
            )
            outputs = operator.apply(values, secondary)
            history = operator.required_history
            for index, value in enumerate(outputs):
                if value is None:
                    continue
                start_index = max(0, index - history + 1)
                start_ts, end_ts = window_bounds(usable, start_index, index)
                observations = index - start_index + 1
                confidence = min(1.0, observations / history) if history else 1.0
                window_records = usable[start_index : index + 1]
                signals.append(
                    make_signal_event(
                        entity_id=entity,
                        signal_type=spec.signal_type,
                        value=value,
                        confidence=confidence,
                        window_start_ts_us=start_ts,
                        window_end_ts_us=end_ts,
                        model_version=spec.model_version,
                        computed_ts_us=end_ts,
                        watermark_us=watermark_us if watermark_us is not None else end_ts,
                        upstream_event_ids=[_event_id(record) for record in window_records],
                        metadata=_metadata(spec, observations),
                    )
                )
    signals.sort(
        key=lambda record: (
            record["window_end_ts_us"],
            record["entity_id"],
            record["signal_type"],
        )
    )
    return signals


def _latest_per_type(
    signals: Sequence[dict[str, Any]], signal_types: Sequence[str]
) -> tuple[int, dict[str, dict[str, Any]]]:
    """Return the latest window end and the latest signal per requested type."""
    latest_end = 0
    selected: dict[str, dict[str, Any]] = {}
    for signal in signals:
        if signal["signal_type"] not in signal_types:
            continue
        end = int(signal["window_end_ts_us"])
        latest_end = max(latest_end, end)
    for signal in signals:
        if signal["signal_type"] not in signal_types:
            continue
        if int(signal["window_end_ts_us"]) != latest_end:
            continue
        current = selected.get(signal["signal_type"])
        if current is None or signal["computed_ts_us"] >= current["computed_ts_us"]:
            selected[signal["signal_type"]] = signal
    return latest_end, selected


def compute_opportunities(
    signals: Iterable[dict[str, Any]],
    specs: Sequence[OpportunitySpec],
    *,
    watermark_us: int | None = None,
) -> list[dict[str, Any]]:
    """Cross-sectionally rank the latest signal per subject/type.

    At most one opportunity is emitted per ``(strategy, subject)``: the latest
    deterministic window wins. ``opportunity_id`` excludes ``computed_ts_us``,
    so repeated runs are idempotent.
    """
    prepared = sorted(
        signals,
        key=lambda record: (
            record["entity_id"],
            record["window_end_ts_us"],
            record["signal_type"],
        ),
    )
    by_entity: dict[str, list[dict[str, Any]]] = {}
    for signal in prepared:
        by_entity.setdefault(signal["entity_id"], []).append(signal)

    opportunities: list[dict[str, Any]] = []
    for spec in specs:
        raw_scores: dict[str, float] = {}
        selected_by_entity: dict[str, dict[str, dict[str, Any]]] = {}
        window_end_by_entity: dict[str, int] = {}
        for entity in sorted(by_entity):
            latest_end, selected = _latest_per_type(by_entity[entity], spec.signal_types)
            if not selected:
                continue
            raw_scores[entity] = sum(float(signal["value"]) for signal in selected.values()) / len(
                selected
            )
            selected_by_entity[entity] = selected
            window_end_by_entity[entity] = latest_end

        ranks = cross_sectional_rank(raw_scores, ascending=spec.ascending)
        snapshot_end = max(window_end_by_entity.values()) if window_end_by_entity else 0
        for entity in sorted(selected_by_entity):
            selected = selected_by_entity[entity]
            window_end = window_end_by_entity[entity]
            window_start = min(int(signal["window_start_ts_us"]) for signal in selected.values())
            signal_ids = sorted(str(signal["signal_id"]) for signal in selected.values())
            raw_score = raw_scores[entity]
            rank = ranks[entity]
            rationale = json.dumps(
                {
                    "raw_score": raw_score,
                    "rank": rank,
                    "signals": {
                        signal_type: float(signal["value"])
                        for signal_type, signal in sorted(selected.items())
                    },
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            opportunities.append(
                make_opportunity_event(
                    strategy=spec.strategy,
                    subject=entity,
                    ranking_score=rank,
                    horizon=spec.horizon,
                    signal_ids=signal_ids,
                    computed_ts_us=snapshot_end,
                    model_version=spec.model_version,
                    window_start_ts_us=window_start,
                    window_end_ts_us=window_end,
                    watermark_us=watermark_us if watermark_us is not None else snapshot_end,
                    rationale=rationale,
                    metadata={
                        "strategy": spec.strategy,
                        "raw_score": repr(raw_score),
                        "rank": repr(rank),
                        "window_end_ts_us": str(window_end),
                        "snapshot_end_ts_us": str(snapshot_end),
                    },
                )
            )
    opportunities.sort(key=lambda record: (record["strategy"], record["subject"]))
    return opportunities


def compute_pipeline(
    records: Iterable[Record],
    signal_specs: Sequence[SignalSpec],
    opportunity_specs: Sequence[OpportunitySpec] = (),
    *,
    watermark_us: int | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Run signals and opportunities over one deterministic record set."""
    signals = compute_signals(records, signal_specs, watermark_us=watermark_us)
    opportunities = compute_opportunities(signals, opportunity_specs, watermark_us=watermark_us)
    return signals, opportunities
