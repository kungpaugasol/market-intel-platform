"""User-facing lazy column DSL. Every method builds a node; nothing computes."""

from __future__ import annotations

from .. import ir
from ..compilers import compile_graph

__all__ = ["Col"]


class Col:
    def __init__(self, node):
        self._node = node

    @classmethod
    def from_array(cls, arr) -> Col:
        return cls(ir.SourceOp(arr))

    def filter(self, predicate) -> Col:
        return Col(ir.FilterOp(self._node, predicate))

    def map(self, fn) -> Col:
        return Col(ir.MapOp(self._node, fn))

    def reduce(self, fn, init, strategy: str = "codegen") -> float:
        node = ir.ReduceOp(self._node, fn, init)
        return compile_graph(node, strategy=strategy)()

    def sum(self, init: float = 0.0, strategy: str = "codegen") -> float:
        return self.reduce(lambda a, b: a + b, init, strategy=strategy)
