"""Generate straight-line Python for a graph, then exec it once.

The generated function has no per-element dispatch: each map is a direct call
and each filter is a plain ``continue``. ``init`` is emitted as the accumulator
seed so codegen and the walk interpreter share identical reduce semantics.
"""

from __future__ import annotations

from ..ir import ops
from ..ir.chain import Graph

__all__ = ["compile_codegen"]


def compile_codegen(graph: Graph):
    ns: dict[str, object] = {"data": graph.source.data, "init": graph.reduce.init}
    lines = ["def _run():", "    acc = init", "    for x in data:", "        val = x"]

    fn_index = 0
    for step in graph.steps:
        if isinstance(step, ops.FilterOp):
            name = f"_f{fn_index}"
            ns[name] = step.predicate
            fn_index += 1
            lines.append(f"        if not {name}(val):")
            lines.append("            continue")
        elif isinstance(step, ops.MapOp):
            name = f"_m{fn_index}"
            ns[name] = step.fn
            fn_index += 1
            lines.append(f"        val = {name}(val)")
        else:  # pragma: no cover - collect_chain already rejects this
            raise TypeError(f"unexpected step: {step!r}")

    ns["_reduce"] = graph.reduce.fn
    lines.append("        acc = _reduce(acc, val)")
    lines.append("    return acc")

    src = "\n".join(lines)
    code = compile(src, "<market_intel_compute.codegen>", "exec")
    exec(code, ns)  # noqa: S102 - generated from a validated chain
    return ns["_run"]
