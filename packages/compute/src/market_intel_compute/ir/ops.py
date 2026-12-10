"""Graph node vocabulary.

Operators are inert data: they describe a chain but never compute anything.
The compiler and runners interpret them. ``ReduceOp.init`` is the *initial
accumulator* and is always folded with the first surviving element, so an empty
input yields ``init`` and a reduce never silently changes its identity.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

__all__ = ["SourceOp", "FilterOp", "MapOp", "ReduceOp"]


@dataclass(frozen=True)
class SourceOp:
    data: Sequence[float]


@dataclass(frozen=True)
class FilterOp:
    parent: Any
    predicate: Callable[[float], bool]


@dataclass(frozen=True)
class MapOp:
    parent: Any
    fn: Callable[[float], float]


@dataclass(frozen=True)
class ReduceOp:
    parent: Any
    fn: Callable[[float, float], float]
    init: float
