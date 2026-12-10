"""Public compile seam: one validated graph, two interchangeable backends."""

from __future__ import annotations

from ..ir.chain import collect_chain
from .codegen import compile_codegen
from .walk import compile_walk

__all__ = ["compile_graph"]

_STRATEGIES = {"codegen": compile_codegen, "walk": compile_walk}


def compile_graph(terminal, strategy: str = "codegen"):
    """Compile ``terminal`` into a zero-argument callable."""
    try:
        backend = _STRATEGIES[strategy]
    except KeyError as exc:
        raise ValueError(f"unknown strategy: {strategy!r}") from exc
    return backend(collect_chain(terminal))
