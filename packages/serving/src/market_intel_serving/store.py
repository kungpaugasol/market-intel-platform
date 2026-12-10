"""In-memory serving store with idempotent upserts.

Signals are keyed by ``signal_id`` (which includes the window end). Opportunities
are keyed by ``opportunity_id``; because the ID excludes wall-clock time, the
store keeps the newest ``computed_ts_us`` for a given ID. This makes Kafka
replays and batch/stream overlap safe.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

__all__ = ["EventStore"]

Record = dict[str, Any]


def _computed(record: dict[str, Any]) -> int:
    return int(record.get("computed_ts_us", 0))


class EventStore:
    def __init__(self) -> None:
        self._signals: dict[str, Record] = {}
        self._opportunities: dict[str, Record] = {}

    def upsert_signal(self, record: Record) -> bool:
        signal_id = record["signal_id"]
        current = self._signals.get(signal_id)
        if current is not None and _computed(current) > _computed(record):
            return False
        if current == record:
            return False
        self._signals[signal_id] = dict(record)
        return True

    def upsert_opportunity(self, record: Record) -> bool:
        opportunity_id = record["opportunity_id"]
        current = self._opportunities.get(opportunity_id)
        if current is not None and _computed(current) > _computed(record):
            return False
        if current == record:
            return False
        self._opportunities[opportunity_id] = dict(record)
        return True

    def upsert_signals(self, records: Iterable[Record]) -> int:
        return sum(1 for record in records if self.upsert_signal(record))

    def upsert_opportunities(self, records: Iterable[Record]) -> int:
        return sum(1 for record in records if self.upsert_opportunity(record))

    def signals(
        self,
        *,
        entity_id: str | None = None,
        signal_type: str | None = None,
        since_us: int | None = None,
    ) -> list[Record]:
        out = [
            record
            for record in self._signals.values()
            if (entity_id is None or record["entity_id"] == entity_id)
            and (signal_type is None or record["signal_type"] == signal_type)
            and (since_us is None or int(record["window_end_ts_us"]) >= since_us)
        ]
        return sorted(
            out,
            key=lambda record: (
                int(record["window_end_ts_us"]),
                record["entity_id"],
                record["signal_type"],
            ),
        )

    def latest_signal(self, entity_id: str, signal_type: str) -> Record | None:
        matches = self.signals(entity_id=entity_id, signal_type=signal_type)
        return matches[-1] if matches else None

    def opportunities(
        self,
        *,
        strategy: str | None = None,
        subject: str | None = None,
        limit: int | None = None,
    ) -> list[Record]:
        out = [
            record
            for record in self._opportunities.values()
            if (strategy is None or record["strategy"] == strategy)
            and (subject is None or record["subject"] == subject)
        ]
        out.sort(key=lambda record: (-float(record["ranking_score"]), record["subject"]))
        if limit is not None:
            if limit < 0:
                raise ValueError("limit must be non-negative")
            out = out[:limit]
        return out

    def top_opportunities(self, limit: int = 10, *, strategy: str | None = None) -> list[Record]:
        return self.opportunities(strategy=strategy, limit=limit)

    def snapshot(self) -> dict[str, list[Record]]:
        return {
            "signals": self.signals(),
            "opportunities": self.opportunities(),
        }

    def __len__(self) -> int:
        return len(self._signals) + len(self._opportunities)
