import random
from array import array

import pytest

from market_intel_compute import ir
from market_intel_compute.baseline import eager_vectorized, row_wise
from market_intel_compute.compilers import compile_graph
from market_intel_compute.dsl import Col


def test_all_three_agree():
    random.seed(0)
    data = array("d", [random.random() * 100 for _ in range(10_000)])
    predicate = lambda x: x > 50  # noqa: E731
    mapfn = lambda x: x * 2  # noqa: E731

    expected = row_wise(data, predicate, mapfn)
    eager = eager_vectorized(data, predicate, mapfn)
    fused = Col.from_array(data).filter(predicate).map(mapfn).sum()

    rtol = 1e-12
    assert abs(eager - expected) <= rtol * abs(expected)
    assert abs(fused - expected) <= rtol * abs(expected)


def test_empty_after_filter_returns_zero():
    data = array("d", [1.0, 2.0, 3.0])
    assert Col.from_array(data).filter(lambda x: x > 100).sum() == 0.0


def test_map_before_filter():
    data = array("d", [1.0, 2.0, 3.0, 4.0])
    fused = Col.from_array(data).map(lambda x: x * 10).filter(lambda x: x > 25).sum()
    assert fused == 70.0


def test_walk_and_codegen_agree():
    data = array("d", [1.0, 2.0, 3.0, 4.0])
    src = ir.SourceOp(data)
    node = ir.ReduceOp(
        ir.MapOp(ir.FilterOp(src, lambda x: x > 2), lambda x: x * 10),
        lambda a, b: a + b,
        0.0,
    )
    assert compile_graph(node, strategy="walk")() == 70.0
    assert compile_graph(node, strategy="codegen")() == 70.0


def test_init_is_the_accumulator_seed():
    data = array("d", [1.0, 2.0, 3.0])
    assert Col.from_array(data).sum(init=10.0) == 16.0
    node = ir.ReduceOp(ir.SourceOp(data), lambda a, b: a * b, 2.0)
    assert compile_graph(node, strategy="walk")() == 12.0
    assert compile_graph(node, strategy="codegen")() == 12.0


def test_init_applies_to_first_element_not_replaced_by_it():
    data = array("d", [1.0, 2.0, 3.0])
    node = ir.ReduceOp(ir.SourceOp(data), lambda a, b: a - b, 100.0)
    # ((100 - 1) - 2) - 3 == 94, i.e. init is folded with the first element.
    assert compile_graph(node, strategy="walk")() == 94.0
    assert compile_graph(node, strategy="codegen")() == 94.0


def test_empty_input_returns_init():
    empty = array("d")
    for init in (0.0, 5.0, -3.5):
        node = ir.ReduceOp(ir.SourceOp(empty), lambda a, b: a + b, init)
        assert compile_graph(node, strategy="walk")() == init
        assert compile_graph(node, strategy="codegen")() == init


def test_random_chains_walk_codegen_parity():
    random.seed(1234)
    for _ in range(100):
        data = array("d", [random.uniform(-50, 50) for _ in range(random.randrange(0, 60))])
        src = ir.SourceOp(data)
        node = src
        for _ in range(random.randrange(0, 6)):
            if random.random() < 0.5:
                threshold = random.uniform(-20, 20)
                node = ir.FilterOp(node, lambda x, t=threshold: x > t)
            else:
                factor = random.uniform(-2, 2)
                node = ir.MapOp(node, lambda x, f=factor: x * f + 1.0)
        init = random.uniform(-10, 10)
        node = ir.ReduceOp(node, lambda a, b: a + b, init)

        walk = compile_graph(node, strategy="walk")()
        gen = compile_graph(node, strategy="codegen")()
        assert walk == pytest.approx(gen, rel=1e-12, abs=1e-9)


def test_graph_must_end_in_reduce():
    src = ir.SourceOp(array("d", [1.0]))
    with pytest.raises(ir.MalformedGraphError):
        compile_graph(ir.MapOp(src, lambda x: x), strategy="walk")


def test_reduce_may_not_appear_in_the_middle():
    src = ir.SourceOp(array("d", [1.0]))
    mid = ir.ReduceOp(src, lambda a, b: a + b, 0.0)
    terminal = ir.ReduceOp(ir.MapOp(mid, lambda x: x), lambda a, b: a + b, 0.0)
    with pytest.raises(ir.MalformedGraphError):
        compile_graph(terminal, strategy="codegen")


def test_cycle_is_rejected():
    src = ir.SourceOp(array("d", [1.0]))
    loop = ir.MapOp(src, lambda x: x)
    # Dataclasses are frozen, so use object.__setattr__ to fabricate a cycle.
    object.__setattr__(loop, "parent", loop)
    with pytest.raises(ir.MalformedGraphError):
        compile_graph(ir.ReduceOp(loop, lambda a, b: a + b, 0.0), strategy="walk")


def test_unknown_strategy_rejected():
    src = ir.SourceOp(array("d", [1.0]))
    node = ir.ReduceOp(src, lambda a, b: a + b, 0.0)
    with pytest.raises(ValueError):
        compile_graph(node, strategy="nope")
