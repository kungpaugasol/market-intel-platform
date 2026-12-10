"""Two obviously-correct reference implementations.

These deliberately do not import the IR/compiler so parity tests compare the
fused engine against independent code paths.
"""

from __future__ import annotations

__all__ = ["row_wise", "eager_vectorized"]


def row_wise(data, predicate, mapfn, init: float = 0.0) -> float:
    total = init
    for x in data:
        if predicate(x):
            total += mapfn(x)
    return total


def eager_vectorized(data, predicate, mapfn, init: float = 0.0) -> float:
    mask = [predicate(x) for x in data]
    filtered = [x for x, m in zip(data, mask, strict=True) if m]
    mapped = [mapfn(x) for x in filtered]
    total = init
    for value in mapped:
        total += value
    return total
