"""Record-oriented runner shared by the batch path (and future streaming).

``RecordStream`` is intentionally small: it lazily filters/maps dictionaries and
delegates numeric reductions to the *same* compiler used by the column DSL, so
batch records and column arrays cannot drift apart. It also carries an optional
explicit watermark so a Stage 3 streaming runner can feed micro-batches through
the same class and apply identical late-event handling.

All execution is deterministic: applying the walk compiler, the codegen
compiler, and ``RecordStream`` to the same values (and the same watermark state)
must produce bit-identical results.
"""

from __future__ import annotations

import operator
from array import array
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from ..dsl import Col

__all__ = ["RecordStream", "DEFAULT_EVENT_TIME_FIELD"]

DEFAULT_EVENT_TIME_FIELD = "event_ts_us"

Record = Mapping[str, Any]
Transform = Callable[[Record], Record]
Predicate = Callable[[Record], bool]


class RecordStream:
    def __init__(
        self,
        records: Iterable[Record],
        steps: tuple[tuple[str, Any], ...] = (),
        watermark_us: int | None = None,
    ) -> None:
        self._records: tuple[Record, ...] = tuple(records)
        self._steps = steps
        if watermark_us is not None:
            self._validate_watermark(watermark_us)
        self._watermark_us = watermark_us

    @classmethod
    def from_records(cls, records: Iterable[Record]) -> RecordStream:
        return cls(records)

    @staticmethod
    def _validate_watermark(value: int) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError("watermark_us must be a non-negative UTC epoch-microseconds int")

    @property
    def watermark_us(self) -> int | None:
        return self._watermark_us

    def with_watermark(self, watermark_us: int) -> RecordStream:
        """Return a copy of this stream with explicit watermark state."""
        self._validate_watermark(watermark_us)
        return RecordStream(self._records, self._steps, watermark_us)

    def _require_watermark(self) -> int:
        if self._watermark_us is None:
            raise ValueError("watermark state is not set; call with_watermark() first")
        return self._watermark_us

    def _derive(self, kind: str, fn: Callable) -> RecordStream:
        return RecordStream(self._records, self._steps + ((kind, fn),), self._watermark_us)

    def filter(self, predicate: Predicate) -> RecordStream:
        return self._derive("filter", predicate)

    def map(self, transform: Transform) -> RecordStream:
        return self._derive("map", transform)

    def ready(self, event_field: str = DEFAULT_EVENT_TIME_FIELD) -> RecordStream:
        """Keep events at or above the watermark (not late)."""
        watermark = self._require_watermark()
        return self.filter(lambda record: record[event_field] >= watermark)

    def late(self, event_field: str = DEFAULT_EVENT_TIME_FIELD) -> RecordStream:
        """Keep events strictly below the watermark (late data)."""
        watermark = self._require_watermark()
        return self.filter(lambda record: record[event_field] < watermark)

    def collect(self) -> list[Record]:
        out: list[Record] = []
        for record in self._records:
            current = record
            for kind, fn in self._steps:
                if kind == "filter":
                    if not fn(current):
                        break
                else:
                    current = fn(current)
            else:
                out.append(current)
        return out

    def field_values(self, field: str) -> array:
        return array("d", (float(record[field]) for record in self.collect()))

    def to_col(self, field: str) -> Col:
        return Col.from_array(self.field_values(field))

    def reduce(
        self,
        field: str,
        fn: Callable[[float, float], float] = operator.add,
        init: float = 0.0,
        *,
        strategy: str = "codegen",
    ) -> float:
        col = self.to_col(field)
        return col.reduce(fn, init, strategy=strategy)

    def count(self) -> int:
        return len(self.collect())

    def __iter__(self):
        return iter(self.collect())

    def __len__(self) -> int:
        return len(self._records)
