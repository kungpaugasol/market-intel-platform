"""Interpreted walk backend. Slower, but easy to debug and trace."""

from __future__ import annotations

from ..ir import ops
from ..ir.chain import Graph

__all__ = ["compile_walk"]


def _run_steps(value: float, steps) -> tuple[bool, float]:
    for step in steps:
        if isinstance(step, ops.FilterOp):
            if not step.predicate(value):
                return False, value
        else:  # MapOp (validation already rejected anything else)
            value = step.fn(value)
    return True, value


def compile_walk(graph: Graph):
    """Return a zero-argument callable executing the graph."""

    def run() -> float:
        acc = graph.reduce.init
        for value in graph.source.data:
            keep, value = _run_steps(value, graph.steps)
            if not keep:
                continue
            acc = graph.reduce.fn(acc, value)
        return acc

    return run
