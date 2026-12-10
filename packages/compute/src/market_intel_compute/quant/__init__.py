"""Shared quant/window operators and their declarative specifications."""

from .operators import (
    cross_sectional_rank,
    momentum,
    rolling_aggregate,
    rolling_correlation,
    rolling_volatility,
    rolling_zscore,
    simple_returns,
)
from .spec import OPERATOR_KINDS, QuantSpec
from .windows import WindowSpec, window_bounds

__all__ = [
    "OPERATOR_KINDS",
    "QuantSpec",
    "WindowSpec",
    "cross_sectional_rank",
    "momentum",
    "rolling_aggregate",
    "rolling_correlation",
    "rolling_volatility",
    "rolling_zscore",
    "simple_returns",
    "window_bounds",
]
