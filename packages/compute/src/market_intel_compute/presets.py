"""Small default model sets used by the batch job and streaming service."""

from __future__ import annotations

from .quant.spec import QuantSpec
from .signals import OpportunitySpec, SignalSpec

__all__ = ["default_opportunity_specs", "default_signal_specs"]


def default_signal_specs() -> tuple[SignalSpec, ...]:
    return (
        SignalSpec("returns", QuantSpec("returns", 1), model_version="returns-v1"),
        SignalSpec(
            "volatility",
            QuantSpec("volatility", 3, annualization=252.0),
            model_version="volatility-v1",
        ),
        SignalSpec("momentum", QuantSpec("momentum", 3), model_version="momentum-v1"),
        SignalSpec("zscore", QuantSpec("zscore", 3), model_version="zscore-v1"),
    )


def default_opportunity_specs() -> tuple[OpportunitySpec, ...]:
    return (
        OpportunitySpec(
            "xsec-momentum",
            ("momentum",),
            horizon="1d",
            model_version="rank-v1",
            ascending=False,
        ),
    )
