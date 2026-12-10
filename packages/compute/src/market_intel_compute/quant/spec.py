"""Declarative quant operator specifications (the shared compute IR).

A :class:`QuantSpec` is inert data: it names an operator and its parameters and
delegates to the pure functions in :mod:`market_intel_compute.quant.operators`.
The batch runner and the streaming runner both resolve specs through this module,
so they cannot drift apart.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from . import operators

__all__ = ["OPERATOR_KINDS", "QuantSpec"]

OPERATOR_KINDS = frozenset(
    {"returns", "volatility", "momentum", "zscore", "correlation", "aggregate"}
)


@dataclass(frozen=True)
class QuantSpec:
    kind: str
    window: int
    field: str = "close"
    secondary_field: str | None = None
    annualization: float = 1.0
    aggregate: str = "mean"
    use_returns: bool = True

    def __post_init__(self) -> None:
        if self.kind not in OPERATOR_KINDS:
            raise ValueError(f"unknown quant operator {self.kind!r}")
        if self.window < 1:
            raise ValueError("window must be >= 1")
        if self.kind == "correlation" and not self.secondary_field:
            raise ValueError("correlation requires secondary_field")
        if self.kind == "aggregate" and self.aggregate not in {
            "sum",
            "mean",
            "min",
            "max",
            "count",
        }:
            raise ValueError(f"unknown aggregate {self.aggregate!r}")

    @property
    def required_history(self) -> int:
        """Number of trailing records needed to define one output value."""
        if self.kind == "returns":
            return 2
        if self.kind in {"volatility", "momentum"}:
            return self.window + 1
        if self.kind == "zscore":
            return self.window
        if self.kind == "correlation":
            return self.window + 1 if self.use_returns else self.window
        return self.window

    def apply(
        self,
        values: Sequence[float],
        secondary: Sequence[float] | None = None,
    ) -> list[float | None]:
        if self.kind == "returns":
            return operators.simple_returns(values)
        if self.kind == "volatility":
            return operators.rolling_volatility(
                values, self.window, annualization=self.annualization
            )
        if self.kind == "momentum":
            return operators.momentum(values, self.window)
        if self.kind == "zscore":
            return operators.rolling_zscore(values, self.window)
        if self.kind == "correlation":
            if secondary is None:
                raise ValueError("correlation requires a secondary series")
            return operators.rolling_correlation(
                values, secondary, self.window, use_returns=self.use_returns
            )
        return operators.rolling_aggregate(values, self.window, self.aggregate)

    def apply_window(
        self,
        values: Sequence[float],
        secondary: Sequence[float] | None = None,
    ) -> float | None:
        """Evaluate the operator and return the value at the latest index."""
        if not values:
            return None
        return self.apply(values, secondary)[-1]
