"""Shared chain collection/validation used by every backend.

Keeping this in one place is what guarantees the walk interpreter and the
code generator see exactly the same graph: same ordering, same validation, same
error messages.
"""

from __future__ import annotations

from dataclasses import dataclass

from . import ops

__all__ = ["MalformedGraphError", "Graph", "collect_chain"]


class MalformedGraphError(ValueError):
    """The operator graph is not a linear chain ending in a ReduceOp."""


@dataclass(frozen=True)
class Graph:
    source: ops.SourceOp
    steps: tuple[object, ...]
    reduce: ops.ReduceOp


def collect_chain(terminal: object) -> Graph:
    """Walk parents from ``terminal`` and validate the resulting chain."""
    chain: list[object] = []
    seen: set[int] = set()
    cur = terminal
    while not isinstance(cur, ops.SourceOp):
        if id(cur) in seen:
            raise MalformedGraphError("operator graph contains a cycle")
        seen.add(id(cur))
        if not isinstance(cur, (ops.FilterOp, ops.MapOp, ops.ReduceOp)):
            raise MalformedGraphError(f"unexpected graph node: {cur!r}")
        chain.append(cur)
        parent = getattr(cur, "parent", None)
        if parent is None:
            raise MalformedGraphError(f"{type(cur).__name__} is missing a parent")
        cur = parent
    chain.reverse()

    if not chain or not isinstance(chain[-1], ops.ReduceOp):
        raise MalformedGraphError("graph must terminate in a ReduceOp")
    for step in chain[:-1]:
        if isinstance(step, ops.ReduceOp):
            raise MalformedGraphError("ReduceOp may only appear as the terminal op")

    return Graph(source=cur, steps=tuple(chain[:-1]), reduce=chain[-1])
