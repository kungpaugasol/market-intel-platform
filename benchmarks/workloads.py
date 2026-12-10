"""Fixed, deterministic benchmark workloads.

Every workload exposes the same shape: a compiled/setup function that is called
outside the timed region and a zero-argument run callable. Inputs are generated
from fixed seeds and fingerprinted so two runs can prove they used identical
data.
"""

from __future__ import annotations

import math
import operator
import random
from array import array
from collections.abc import Mapping
from typing import Any

from market_intel_codec import decode_ohlcv, encode_ohlcv
from market_intel_compute.baseline import eager_vectorized, row_wise
from market_intel_compute.compilers import compile_graph
from market_intel_compute.ir import FilterOp, MapOp, ReduceOp, SourceOp
from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_compute.signals import compute_pipeline
from market_intel_compute.streaming import StreamProcessor
from market_intel_contracts.serialization import encode_market_event
from market_intel_ingestion.streaming import (
    TOPIC_RAW,
    ComputeService,
    MemoryBus,
    MemoryPublisher,
    StreamConfig,
)
from market_intel_serving import EventStore, StoreSink

from .harness import BenchmarkDefinition, Tolerances, fingerprint_bytes, fingerprint_json

__all__ = [
    "COMPARISONS",
    "codec_definitions",
    "e2e_definitions",
    "fusion_definitions",
    "pipeline_definitions",
]

BASE_TS_US = 1_700_000_000_000_000

COMPARISONS = (
    ("fusion_codegen", "fusion_rowwise", "codegen_vs_rowwise"),
    ("fusion_codegen", "fusion_walk", "codegen_vs_walk"),
    ("fusion_codegen", "fusion_eager_vectorized", "codegen_vs_eager"),
    ("pipeline_stream", "pipeline_batch", "stream_vs_batch"),
)


def _approx_equal(left: float, right: float, tolerances: Tolerances) -> bool:
    return math.isclose(
        left,
        right,
        rel_tol=tolerances.numeric_rtol,
        abs_tol=tolerances.numeric_atol,
    )


def _fusion_data(events: int, seed: int = 1) -> array:
    rng = random.Random(seed)
    return array("d", (rng.random() * 100.0 for _ in range(events)))


def fusion_definitions(events: int, tolerances: Tolerances) -> list[BenchmarkDefinition]:
    data = _fusion_data(events)
    predicate = lambda value: value > 50.0  # noqa: E731
    mapfn = lambda value: value * 2.0 + 1.0  # noqa: E731
    expected = row_wise(data, predicate, mapfn)
    source = SourceOp(data)
    node = ReduceOp(MapOp(FilterOp(source, predicate), mapfn), operator.add, 0.0)
    fused = compile_graph(node, strategy="codegen")
    walk = compile_graph(node, strategy="walk")
    fingerprint = fingerprint_bytes(data.tobytes() + b"|>50|*2+1")

    def verify(label: str):
        def check(value: float) -> None:
            if not _approx_equal(value, expected, tolerances):
                raise AssertionError(f"{label} result {value!r} != reference {expected!r}")

        return check

    return [
        BenchmarkDefinition(
            name="fusion_codegen",
            events=events,
            make_run=lambda: fused,
            verify=verify("codegen"),
            bytes_processed=events * 8,
            input_fingerprint=fingerprint,
        ),
        BenchmarkDefinition(
            name="fusion_walk",
            events=events,
            make_run=lambda: walk,
            verify=verify("walk"),
            bytes_processed=events * 8,
            input_fingerprint=fingerprint,
        ),
        BenchmarkDefinition(
            name="fusion_rowwise",
            events=events,
            make_run=lambda: lambda: row_wise(data, predicate, mapfn),
            verify=verify("rowwise"),
            bytes_processed=events * 8,
            input_fingerprint=fingerprint,
        ),
        BenchmarkDefinition(
            name="fusion_eager_vectorized",
            events=events,
            make_run=lambda: lambda: eager_vectorized(data, predicate, mapfn),
            verify=verify("eager"),
            bytes_processed=events * 8,
            input_fingerprint=fingerprint,
        ),
    ]


def _pipeline_records(entities: int, rows_per_entity: int, seed: int = 2) -> list[dict]:
    rng = random.Random(seed)
    records: list[dict] = []
    for entity_index in range(entities):
        entity = f"E{entity_index:02d}"
        base = 50.0 + entity_index * 10.0
        price = base
        for i in range(rows_per_entity):
            wave = math.sin((i + rng.random()) / 3.0) * 2.0
            price = base + wave + i * 0.05
            event_ts = BASE_TS_US + i * 1_000_000
            records.append(
                {
                    "event_id": f"{entity}-{i}",
                    "entity_id": entity,
                    "entity_type": "EQUITY",
                    "event_type": "BAR",
                    "event_ts_us": event_ts,
                    "ingest_ts_us": event_ts + 1_000,
                    "seq": i,
                    "source": "bench",
                    "schema_version": "1.0",
                    "close": price,
                    "open": price - 0.1,
                    "high": price + 0.5,
                    "low": price - 0.5,
                    "volume": 1_000.0 + i * 3.0,
                }
            )
    records.sort(key=lambda record: (record["event_ts_us"], record["entity_id"]))
    return records


def _pipeline_digest(signals: list[dict], opportunities: list[dict]) -> str:
    # Opportunities are upserted by id, so compare the final unique key set.
    payload = {
        "signals": sorted({signal["signal_id"] for signal in signals}),
        "opportunities": sorted({opportunity["opportunity_id"] for opportunity in opportunities}),
    }
    return fingerprint_json(payload)


def _stream_run(
    records: list[dict],
    *,
    chunk_size: int,
    allowed_lateness_us: int,
) -> tuple[list[dict], list[dict]]:
    stream = StreamProcessor(
        default_signal_specs(),
        default_opportunity_specs(),
        allowed_lateness_us=allowed_lateness_us,
    )
    signals: list[dict] = []
    opportunities: list[dict] = []
    for start in range(0, len(records), chunk_size):
        result = stream.observe(records[start : start + chunk_size])
        signals.extend(result.signals)
        opportunities.extend(result.opportunities)
    flushed = stream.flush()
    signals.extend(flushed.signals)
    opportunities.extend(flushed.opportunities)
    return signals, opportunities


def pipeline_definitions(
    entities: int,
    rows_per_entity: int,
    *,
    chunk_size: int,
    tolerances: Tolerances,
) -> list[BenchmarkDefinition]:
    records = _pipeline_records(entities, rows_per_entity)
    signal_specs = default_signal_specs()
    opportunity_specs = default_opportunity_specs()
    expected_signals, expected_opportunities = compute_pipeline(
        records, signal_specs, opportunity_specs, watermark_us=0
    )
    expected_digest = _pipeline_digest(expected_signals, expected_opportunities)
    earliest = min(record["event_ts_us"] for record in records)
    latest = max(record["event_ts_us"] for record in records)
    spec_fingerprint = fingerprint_json(
        {
            "signals": [spec.signal_type for spec in signal_specs],
            "opportunities": [spec.strategy for spec in opportunity_specs],
        }
    )
    fingerprint = fingerprint_json(records) + ":" + spec_fingerprint

    def verify_digest(result: tuple[list[dict], list[dict]]) -> None:
        signals, opportunities = result
        digest = _pipeline_digest(signals, opportunities)
        if digest != expected_digest:
            raise AssertionError(f"pipeline digest {digest} != expected {expected_digest}")
        if len({signal["signal_id"] for signal in signals}) != len(
            {signal["signal_id"] for signal in expected_signals}
        ) or len({opportunity["opportunity_id"] for opportunity in opportunities}) != len(
            {opportunity["opportunity_id"] for opportunity in expected_opportunities}
        ):
            raise AssertionError("pipeline unique output counts changed")

    return [
        BenchmarkDefinition(
            name="pipeline_batch",
            events=len(records),
            make_run=lambda: (
                lambda: compute_pipeline(records, signal_specs, opportunity_specs, watermark_us=0)
            ),
            verify=verify_digest,
            input_fingerprint=fingerprint,
        ),
        BenchmarkDefinition(
            name="pipeline_stream",
            events=len(records),
            make_run=lambda: (
                lambda: _stream_run(
                    records,
                    chunk_size=chunk_size,
                    allowed_lateness_us=latest - earliest,
                )
            ),
            verify=verify_digest,
            input_fingerprint=fingerprint,
        ),
    ]


_CODEC_SYMBOLS = ("AAPL", "MSFT", "NVDA")


def _codec_rows(rows: int, seed: int = 3) -> tuple[list[dict], list[str]]:
    rng = random.Random(seed)
    payload: list[dict] = []
    symbols: list[str] = []
    for i in range(rows):
        timestamp = BASE_TS_US + i * 60_000_000
        base = 100.0 + (i % len(_CODEC_SYMBOLS)) * 25.0
        close = base + math.sin(i / 5.0) * 2.0 + rng.random() * 0.1
        payload.append(
            {
                "timestamp": timestamp,
                "open": close - 0.25,
                "high": close + 0.5,
                "low": close - 0.5,
                "close": close,
                "volume": 1_000.0 + i * 0.1,
            }
        )
        symbols.append(_CODEC_SYMBOLS[i % len(_CODEC_SYMBOLS)])
    return payload, symbols


def _wire_record(record: Mapping[str, Any]) -> dict[str, Any]:
    event = dict(record)
    event["payload"] = {
        "interval": "1d",
        "bar_start_ts_us": record["event_ts_us"],
        "open": record["open"],
        "high": record["high"],
        "low": record["low"],
        "close": record["close"],
        "volume": record["volume"],
    }
    return event


def e2e_definitions(
    entities: int,
    rows_per_entity: int,
    *,
    chunk_size: int,
    tolerances: Tolerances,
) -> list[BenchmarkDefinition]:
    """Full raw -> compute -> sink run through the in-memory Kafka stand-in."""
    records = _pipeline_records(entities, rows_per_entity)
    wire = [_wire_record(record) for record in records]
    encoded = [encode_market_event(record) for record in wire]
    earliest = min(record["event_ts_us"] for record in records)
    latest = max(record["event_ts_us"] for record in records)
    signal_specs = default_signal_specs()
    opportunity_specs = default_opportunity_specs()
    expected_signals, expected_opportunities = compute_pipeline(
        records, signal_specs, opportunity_specs, watermark_us=earliest
    )
    expected_digest = _pipeline_digest(expected_signals, expected_opportunities)
    fingerprint = fingerprint_json([record["event_id"] for record in records])

    def run_once() -> dict[str, list[dict]]:
        bus = MemoryBus()
        for record, value in zip(wire, encoded, strict=True):
            bus.publish(TOPIC_RAW, record["entity_id"].encode(), value)
        store = EventStore()
        service = ComputeService(
            bus.consumer(TOPIC_RAW, "bench-e2e"),
            MemoryPublisher(bus),
            StoreSink(store),
            StoreSink(store),
            config=StreamConfig(allowed_lateness_us=latest - earliest),
            signal_specs=signal_specs,
            opportunity_specs=opportunity_specs,
        )
        try:
            service.run_until_idle(max_records=chunk_size)
        finally:
            service.close()
        return store.snapshot()

    def verify(snapshot: dict[str, list[dict]]) -> None:
        digest = _pipeline_digest(snapshot["signals"], snapshot["opportunities"])
        if digest != expected_digest:
            raise AssertionError(f"e2e sink digest {digest} != expected {expected_digest}")

    return [
        BenchmarkDefinition(
            name="e2e_stream_service",
            events=len(records),
            make_run=lambda: run_once,
            verify=verify,
            bytes_processed=sum(len(value) for value in encoded),
            input_fingerprint=fingerprint,
            metrics={
                "wire_bytes": float(sum(len(value) for value in encoded)),
                "raw_records": float(len(records)),
            },
        )
    ]


def codec_definitions(rows: int, tolerances: Tolerances) -> list[BenchmarkDefinition]:
    payload, symbols = _codec_rows(rows)
    encoded = encode_ohlcv(payload, symbols=symbols)
    expected_bytes = fingerprint_bytes(encoded)
    expected_closes = [row["close"] for row in payload]
    fingerprint = fingerprint_json({"rows": payload, "symbols": symbols})
    raw_bytes = rows * 6 * 8  # timestamp + OHLCV as int64/float64
    compression_ratio = raw_bytes / len(encoded) if encoded else 0.0
    codec_metrics = {
        "raw_bytes": float(raw_bytes),
        "encoded_bytes": float(len(encoded)),
        "compression_ratio": compression_ratio,
        "bytes_per_row": len(encoded) / rows if rows else 0.0,
    }

    def verify_encode(data: bytes) -> None:
        if fingerprint_bytes(data) != expected_bytes:
            raise AssertionError("encoded bytes changed for fixed input")

    def verify_decode(decoded: tuple[int, dict[str, list]]) -> None:
        count, columns = decoded
        if count != rows:
            raise AssertionError(f"decoded row count {count} != {rows}")
        closes = columns["close"]
        for index, (actual, expected) in enumerate(zip(closes, expected_closes, strict=True)):
            if not _approx_equal(float(actual), float(expected), tolerances):
                raise AssertionError(f"decode close mismatch at row {index}")

    return [
        BenchmarkDefinition(
            name="codec_encode_ohlcv",
            events=rows,
            make_run=lambda: lambda: encode_ohlcv(payload, symbols=symbols),
            verify=verify_encode,
            bytes_processed=len(encoded),
            input_fingerprint=fingerprint,
            metrics=dict(codec_metrics),
        ),
        BenchmarkDefinition(
            name="codec_decode_ohlcv",
            events=rows,
            make_run=lambda: lambda: decode_ohlcv(encoded),
            verify=verify_decode,
            bytes_processed=len(encoded),
            input_fingerprint=fingerprint,
            metrics=dict(codec_metrics),
        ),
    ]
