"""Window definitions and timestamp bounds shared by all runners."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

__all__ = ["WindowSpec", "window_bounds"]

Record = Mapping[str, Any]


@dataclass(frozen=True)
class WindowSpec:
    """A count-based window.

    ``kind`` is ``rolling`` (trailing, the default) or ``tumbling`` (fixed
    non-overlapping blocks). Stage 3 operators use rolling windows; the field is
    modelled explicitly so a future streaming engine can share the definition.
    """

    size: int
    kind: str = "rolling"
    min_periods: int = 1

    def __post_init__(self) -> None:
        if self.size < 1:
            raise ValueError("window size must be >= 1")
        if self.kind not in {"rolling", "tumbling"}:
            raise ValueError("window kind must be 'rolling' or 'tumbling'")
        if not 1 <= self.min_periods <= self.size:
            raise ValueError("min_periods must be within [1, size]")

    def start_index(self, index: int) -> int:
        if self.kind == "tumbling":
            return (index // self.size) * self.size
        return max(0, index - self.size + 1)


def window_bounds(
    records: list[Record],
    start_index: int,
    end_index: int,
    *,
    time_field: str = "event_ts_us",
) -> tuple[int, int]:
    """Return inclusive ``(start_ts_us, end_ts_us)`` for a window slice."""
    if not records:
        raise ValueError("cannot derive window bounds from an empty slice")
    start = max(0, start_index)
    end = min(len(records) - 1, end_index)
    if start > end:
        raise ValueError("start_index must be <= end_index")
    return int(records[start][time_field]), int(records[end][time_field])
