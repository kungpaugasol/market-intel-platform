"""Active parity tests: walk vs. codegen vs. RecordStream vs. reference.

These tests do not merely execute each backend; every case asserts the actual
numeric result against an independent reference evaluator and then asserts the
three production backends are bit-identical to each other.
"""

from __future__ import annotations

import operator
import random
from array import array
from typing import Any

import pytest

from market_intel_compute import ir
from market_intel_compute.compilers import compile_graph
from market_intel_compute.runners import RecordStream

Step = tuple[str, Any]


def build_graph(values, steps: list[Step], reduce_fn, init: float):
    node: Any = ir.SourceOp(values)
    for kind, fn in steps:
        node = ir.FilterOp(node, fn) if kind == "filter" else ir.MapOp(node, fn)
    return ir.ReduceOp(node, reduce_fn, init)


def compile_result(values, steps, reduce_fn, init, strategy: str) -> float:
    return compile_graph(build_graph(values, steps, reduce_fn, init), strategy=strategy)()


def reference(values, steps, reduce_fn, init: float) -> float:
    """Independent, deliberately simple evaluator (no IR/compiler/runner)."""
    acc = init
    for value in values:
        keep = True
        for kind, fn in steps:
            if kind == "filter":
                if not fn(value):
                    keep = False
                    break
            else:
                value = fn(value)
        if keep:
            acc = reduce_fn(acc, value)
    return acc


def to_record_stream(
    records: list[dict[str, Any]],
    steps: list[Step],
    *,
    watermark: int | None = None,
    keep_late: bool = False,
    field: str = "value",
) -> RecordStream:
    stream = RecordStream.from_records(records)
    if watermark is not None:
        stream = stream.with_watermark(watermark)
        stream = stream.late() if keep_late else stream.ready()
    for kind, fn in steps:
        if kind == "filter":
            stream = stream.filter(lambda record, f=fn, fld=field: f(record[fld]))
        else:

            def _map(record, f=fn, fld=field):
                return {**record, fld: f(record[fld])}

            stream = stream.map(_map)
    return stream


def random_steps(rng: random.Random, count: int) -> list[Step]:
    steps: list[Step] = []
    for _ in range(count):
        if rng.random() < 0.5:
            threshold = rng.uniform(-50, 50)
            steps.append(("filter", lambda x, t=threshold: x > t))
        else:
            factor = rng.uniform(-2, 2)
            offset = rng.uniform(-5, 5)
            steps.append(("map", lambda x, f=factor, o=offset: x * f + o))
    return steps


@pytest.mark.parametrize("seed", range(40))
def test_walk_codegen_recordstream_match_reference(seed: int) -> None:
    rng = random.Random(seed)
    values = array("d", [rng.uniform(-100, 100) for _ in range(rng.randrange(0, 80))])
    steps = random_steps(rng, rng.randrange(0, 6))
    reduce_fn = rng.choice([operator.add, operator.sub])
    init = rng.uniform(-10, 10)

    expected = reference(values, steps, reduce_fn, init)
    walk = compile_result(values, steps, reduce_fn, init, "walk")
    codegen = compile_result(values, steps, reduce_fn, init, "codegen")

    records = [{"value": value, "event_ts_us": 1_000 + i} for i, value in enumerate(values)]
    stream = to_record_stream(records, steps)
    stream_walk = stream.reduce("value", reduce_fn, init, strategy="walk")
    stream_codegen = stream.reduce("value", reduce_fn, init, strategy="codegen")

    assert walk == expected
    assert codegen == expected
    assert stream_walk == expected
    assert stream_codegen == expected
    # Strongest claim: all execution paths are bit-identical over same inputs.
    assert walk == codegen == stream_walk == stream_codegen


def _events(rng: random.Random, count: int = 60) -> list[dict[str, Any]]:
    return [{"event_ts_us": 1_000 + i * 10, "value": rng.uniform(-50, 50)} for i in range(count)]


@pytest.mark.parametrize("watermark", [0, 1_000, 1_050, 1_200, 1_400, 2_000])
def test_watermark_state_parity(watermark: int) -> None:
    rng = random.Random(1234)
    events = _events(rng)
    steps = random_steps(rng, 4)
    reduce_fn = operator.add
    init = 7.5

    ready = [event for event in events if event["event_ts_us"] >= watermark]
    late = [event for event in events if event["event_ts_us"] < watermark]
    if 1_000 < watermark < 1_590:
        assert ready and late, "intermediate watermarks must split the input"
    ready_values = array("d", [event["value"] for event in ready])

    expected = reference(ready_values, steps, reduce_fn, init)
    walk = compile_result(ready_values, steps, reduce_fn, init, "walk")
    codegen = compile_result(ready_values, steps, reduce_fn, init, "codegen")

    stream = to_record_stream(events, steps, watermark=watermark)
    stream_walk = stream.reduce("value", reduce_fn, init, strategy="walk")
    stream_codegen = stream.reduce("value", reduce_fn, init, strategy="codegen")

    assert walk == expected
    assert codegen == expected
    assert stream_walk == expected
    assert stream_codegen == expected
    assert walk == codegen == stream_walk == stream_codegen

    # The runner's watermark partition matches the direct partition exactly.
    partitioned = RecordStream.from_records(events).with_watermark(watermark)
    assert partitioned.ready().count() == len(ready)
    assert partitioned.late().count() == len(late)


def test_ready_and_late_partition_sum_to_total() -> None:
    rng = random.Random(77)
    events = _events(rng)
    steps = random_steps(rng, 3)
    watermark = 1_250
    stream = to_record_stream(events, steps)

    total = stream.reduce("value", operator.add, 0.0, strategy="codegen")
    ready = to_record_stream(events, steps, watermark=watermark).reduce(
        "value", operator.add, 0.0, strategy="walk"
    )
    late = to_record_stream(events, steps, watermark=watermark, keep_late=True).reduce(
        "value", operator.add, 0.0, strategy="codegen"
    )
    # Splitting the input changes float summation order, so compare tightly.
    assert ready + late == pytest.approx(total, rel=1e-12, abs=1e-9)


def test_watermark_changes_result_when_data_is_dropped() -> None:
    rng = random.Random(9)
    events = _events(rng)
    stream = RecordStream.from_records(events)
    no_late = stream.with_watermark(0).ready().reduce("value", operator.add, 0.0)
    dropped = stream.with_watermark(2_000).ready().reduce("value", operator.add, 0.0)
    assert no_late != dropped


def test_watermark_state_is_explicit_and_immutable() -> None:
    events = _events(random.Random(5), count=3)
    base = RecordStream.from_records(events)
    assert base.watermark_us is None
    with pytest.raises(ValueError):
        base.ready()
    with pytest.raises(ValueError):
        base.late()
    with pytest.raises(ValueError):
        base.with_watermark(-1)
    with pytest.raises(ValueError):
        base.with_watermark(True)  # type: ignore[arg-type]

    with_wm = base.with_watermark(1_010)
    assert with_wm.watermark_us == 1_010
    assert base.watermark_us is None  # original is untouched
    # Derived streams retain watermark state.
    assert with_wm.filter(lambda record: True).watermark_us == 1_010
