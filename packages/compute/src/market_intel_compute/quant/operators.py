"""Deterministic quant operators.

Every operator is pure and operates on a sequence of floats. Outputs are aligned
with the input (``out[i]`` is computed from data up to and including ``i``) and
``None`` marks an undefined value (insufficient history, zero variance, or a
non-finite input). Batch and streaming runners both call these exact functions;
parity therefore reduces to feeding identical trailing windows in identical
order.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

__all__ = [
    "cross_sectional_rank",
    "momentum",
    "rolling_aggregate",
    "rolling_correlation",
    "rolling_volatility",
    "rolling_zscore",
    "simple_returns",
]

Values = Sequence[float]
Output = list[float | None]


def _finite(value: float) -> bool:
    return math.isfinite(value)


def _mean(values: Sequence[float]) -> float:
    return math.fsum(values) / len(values)


def _sample_stdev(values: Sequence[float]) -> float | None:
    if len(values) < 2:
        return None
    mean = _mean(values)
    variance = math.fsum((value - mean) ** 2 for value in values) / (len(values) - 1)
    return math.sqrt(variance)


def _trailing(values: Sequence[float], index: int, window: int) -> list[float] | None:
    start = index - window + 1
    if start < 0:
        return None
    window_values = list(values[start : index + 1])
    if len(window_values) != window or any(not _finite(value) for value in window_values):
        return None
    return window_values


def simple_returns(values: Values) -> Output:
    """Simple returns ``v[i] / v[i-1] - 1``; first value is undefined."""
    out: Output = [None] * len(values)
    for i in range(1, len(values)):
        previous = values[i - 1]
        current = values[i]
        if _finite(previous) and _finite(current) and previous != 0.0:
            out[i] = current / previous - 1.0
    return out


def rolling_volatility(values: Values, window: int, *, annualization: float = 1.0) -> Output:
    """Rolling sample standard deviation of simple returns.

    Requires ``window`` returns, i.e. ``window + 1`` prices, so the first
    defined output is at index ``window``.
    """
    if window < 2:
        raise ValueError("volatility window must be >= 2")
    if not _finite(annualization) or annualization < 0:
        raise ValueError("annualization must be a finite non-negative number")
    returns = simple_returns(values)
    out: Output = [None] * len(values)
    scale = math.sqrt(annualization)
    for i in range(len(values)):
        start = i - window + 1
        if start < 0:
            continue
        window_returns = returns[start : i + 1]
        if any(value is None for value in window_returns):
            continue
        stdev = _sample_stdev([value for value in window_returns if value is not None])
        if stdev is not None:
            out[i] = stdev * scale
    return out


def momentum(values: Values, window: int) -> Output:
    """Percent change over ``window`` observations."""
    if window < 1:
        raise ValueError("momentum window must be >= 1")
    out: Output = [None] * len(values)
    for i in range(window, len(values)):
        previous = values[i - window]
        current = values[i]
        if _finite(previous) and _finite(current) and previous != 0.0:
            out[i] = current / previous - 1.0
    return out


def rolling_zscore(values: Values, window: int) -> Output:
    """``(x - rolling_mean) / rolling_sample_stdev``; zero variance is undefined."""
    if window < 2:
        raise ValueError("z-score window must be >= 2")
    out: Output = [None] * len(values)
    for i in range(len(values)):
        window_values = _trailing(values, i, window)
        if window_values is None:
            continue
        stdev = _sample_stdev(window_values)
        if stdev is None or stdev == 0.0:
            continue
        out[i] = (window_values[-1] - _mean(window_values)) / stdev
    return out


def rolling_correlation(
    left: Values,
    right: Values,
    window: int,
    *,
    use_returns: bool = True,
) -> Output:
    """Rolling Pearson correlation of returns (or levels) over ``window``."""
    if window < 2:
        raise ValueError("correlation window must be >= 2")
    if len(left) != len(right):
        raise ValueError("correlation inputs must have equal length")
    left_series = simple_returns(left) if use_returns else list(left)
    right_series = simple_returns(right) if use_returns else list(right)
    out: Output = [None] * len(left)
    for i in range(len(left)):
        start = i - window + 1
        if start < 0:
            continue
        xs = left_series[start : i + 1]
        ys = right_series[start : i + 1]
        if any(value is None for value in xs) or any(value is None for value in ys):
            continue
        x_values = [float(value) for value in xs if value is not None]
        y_values = [float(value) for value in ys if value is not None]
        if any(not _finite(value) for value in x_values + y_values):
            continue
        x_mean = _mean(x_values)
        y_mean = _mean(y_values)
        covariance = math.fsum(
            (x - x_mean) * (y - y_mean) for x, y in zip(x_values, y_values, strict=True)
        )
        x_var = math.fsum((x - x_mean) ** 2 for x in x_values)
        y_var = math.fsum((y - y_mean) ** 2 for y in y_values)
        if x_var == 0.0 or y_var == 0.0:
            continue
        out[i] = covariance / math.sqrt(x_var * y_var)
    return out


_AGGREGATES = frozenset({"sum", "mean", "min", "max", "count"})


def rolling_aggregate(values: Values, window: int, kind: str = "mean") -> Output:
    """Rolling sum/mean/min/max/count; partial windows are allowed."""
    if window < 1:
        raise ValueError("aggregate window must be >= 1")
    if kind not in _AGGREGATES:
        raise ValueError(f"unknown aggregate {kind!r}")
    out: Output = [None] * len(values)
    for i in range(len(values)):
        start = max(0, i - window + 1)
        window_values = [value for value in values[start : i + 1] if _finite(value)]
        if not window_values:
            continue
        if kind == "sum":
            out[i] = math.fsum(window_values)
        elif kind == "mean":
            out[i] = _mean(window_values)
        elif kind == "min":
            out[i] = min(window_values)
        elif kind == "max":
            out[i] = max(window_values)
        else:
            out[i] = float(len(window_values))
    return out


def cross_sectional_rank(scores: dict[str, float], *, ascending: bool = True) -> dict[str, float]:
    """Rank scores deterministically and normalise to ``[0, 1]``.

    Ties receive the average of their ordinal ranks. Ties are broken by the
    subject key before ranking so the result never depends on dict order.
    """
    if not scores:
        return {}
    for subject, score in scores.items():
        if not _finite(score):
            raise ValueError(f"score for {subject!r} must be finite")
    ordered = sorted(scores.items(), key=lambda item: (item[1], item[0]))
    n = len(ordered)
    if n == 1:
        return {ordered[0][0]: 0.0}

    ranks: dict[str, float] = {}
    index = 0
    while index < n:
        end = index
        score = ordered[index][1]
        while end + 1 < n and ordered[end + 1][1] == score:
            end += 1
        average_rank = (index + end) / 2.0 + 1.0
        normalised = (average_rank - 1.0) / (n - 1)
        # ``ranking_score`` is a goodness score: 1.0 is the best subject.
        if ascending:
            normalised = 1.0 - normalised
        for position in range(index, end + 1):
            ranks[ordered[position][0]] = normalised
        index = end + 1
    return ranks
