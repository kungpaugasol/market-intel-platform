"""Lean streaming window processor.

The processor keeps the accepted record buffer, derives a monotonic watermark,
and reuses :func:`market_intel_compute.signals.compute_pipeline` for evaluation.
It emits only newly-created signals and newer opportunities, so downstream sinks
can remain idempotent on contract IDs. Records below the watermark are returned
as ``late`` for dead-lettering.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from .signals import (
    OpportunitySpec,
    SignalSpec,
    compute_pipeline,
    partition_by_watermark,
)

__all__ = ["ProcessResult", "StreamProcessor"]

Record = Mapping[str, Any]


@dataclass
class ProcessResult:
    signals: list[dict[str, Any]] = field(default_factory=list)
    opportunities: list[dict[str, Any]] = field(default_factory=list)
    late: list[dict[str, Any]] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.signals or self.opportunities or self.late)


class StreamProcessor:
    def __init__(
        self,
        signal_specs: Iterable[SignalSpec],
        opportunity_specs: Iterable[OpportunitySpec] = (),
        *,
        allowed_lateness_us: int = 0,
    ) -> None:
        if isinstance(allowed_lateness_us, bool) or allowed_lateness_us < 0:
            raise ValueError("allowed_lateness_us must be a non-negative int")
        self._signal_specs = tuple(signal_specs)
        self._opportunity_specs = tuple(opportunity_specs)
        self._allowed_lateness_us = allowed_lateness_us
        self._records: list[Record] = []
        self._max_event_ts_us = 0
        self._emitted_signals: dict[str, dict[str, Any]] = {}
        self._emitted_opportunities: dict[str, dict[str, Any]] = {}
        self._emitted_late_ids: set[str] = set()

    @property
    def watermark_us(self) -> int:
        return max(0, self._max_event_ts_us - self._allowed_lateness_us)

    @property
    def record_count(self) -> int:
        return len(self._records)

    def observe(self, records: Iterable[Record]) -> ProcessResult:
        """Append records, advance the watermark, and emit incremental output."""
        for record in records:
            self._records.append(record)
            event_ts = self._record_ts(record)
            if event_ts > self._max_event_ts_us:
                self._max_event_ts_us = event_ts
        return self._evaluate()

    def flush(self) -> ProcessResult:
        """Evaluate the accepted buffer at its current watermark."""
        return self._evaluate()

    @staticmethod
    def _record_ts(record: Record) -> int:
        value = record.get("event_ts_us")
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        payload = record.get("payload")
        if isinstance(payload, Mapping):
            value = payload.get("bar_start_ts_us")
            if isinstance(value, int) and not isinstance(value, bool):
                return value
        raise ValueError(f"record has no event timestamp: {record!r}")

    def _evaluate(self) -> ProcessResult:
        watermark = self.watermark_us
        ready, late = partition_by_watermark(self._records, watermark)
        signals, opportunities = compute_pipeline(
            ready,
            self._signal_specs,
            self._opportunity_specs,
            watermark_us=watermark,
        )

        new_signals: list[dict[str, Any]] = []
        for signal in signals:
            signal_id = str(signal["signal_id"])
            computed = int(signal["computed_ts_us"])
            previous = self._emitted_signals.get(signal_id)
            if previous is not None:
                if computed < int(previous["computed_ts_us"]):
                    continue
                if computed == int(previous["computed_ts_us"]) and previous == signal:
                    continue
            # Out-of-order arrivals can correct an already-emitted window, so a
            # changed record with the same id is re-emitted for idempotent upsert.
            self._emitted_signals[signal_id] = dict(signal)
            new_signals.append(signal)

        new_opportunities: list[dict[str, Any]] = []
        for opportunity in opportunities:
            opportunity_id = str(opportunity["opportunity_id"])
            computed = int(opportunity["computed_ts_us"])
            previous = self._emitted_opportunities.get(opportunity_id)
            if previous is not None:
                if computed < int(previous["computed_ts_us"]):
                    continue
                if computed == int(previous["computed_ts_us"]) and previous == opportunity:
                    continue
            self._emitted_opportunities[opportunity_id] = dict(opportunity)
            new_opportunities.append(opportunity)

        new_late: list[dict[str, Any]] = []
        for record in late:
            fallback = f"{record.get('entity_id')}|{self._record_ts(record)}"
            key = str(record.get("event_id") or fallback)
            if key in self._emitted_late_ids:
                continue
            self._emitted_late_ids.add(key)
            new_late.append(dict(record))

        return ProcessResult(
            signals=new_signals,
            opportunities=new_opportunities,
            late=new_late,
        )
