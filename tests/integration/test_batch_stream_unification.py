"""Batch ingestion and the streaming service converge on one serving state.

The batch path runs vendor bars -> Parquet bronze -> shared operators -> Parquet
signals/opportunities. The streaming path feeds the *same* bronze records through
the Kafka-shaped compute service into an idempotent in-memory store. Both paths
must produce identical contract IDs and values, and replaying either path must
not create duplicates.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_contracts.serialization import encode_market_event
from market_intel_ingestion.batch.analytics import read_bronze_records, run_batch_analytics
from market_intel_ingestion.batch.job import run_batch_ingestion
from market_intel_ingestion.batch.sources import SyntheticSource
from market_intel_ingestion.common.config import BatchConfig
from market_intel_ingestion.streaming import (
    TOPIC_RAW,
    ComputeService,
    MemoryBus,
    MemoryPublisher,
    StreamConfig,
)
from market_intel_serving import EventStore, StoreSink, load_store

pytestmark = pytest.mark.integration

START = date(2026, 1, 5)
END = date(2026, 1, 30)
SYMBOLS = ["AAPL", "MSFT", "NVDA"]


def _config(tmp_path: Path) -> BatchConfig:
    return BatchConfig(
        bronze_root=tmp_path,
        dataset="records",
        max_retries=2,
        retry_base_seconds=0.0,
    )


def _lateness(records: list[dict]) -> int:
    return max(record["event_ts_us"] for record in records) - min(
        record["event_ts_us"] for record in records
    )


def _wire_record(record: dict) -> dict:
    """Bronze Parquet is flat; the wire contract nests the BAR payload."""
    if record.get("event_type") != "BAR" or record.get("payload"):
        return record
    event = dict(record)
    event["payload"] = {
        "interval": record.get("interval", "1d"),
        "bar_start_ts_us": record.get("bar_start_ts_us", record["event_ts_us"]),
        "open": record["open"],
        "high": record["high"],
        "low": record["low"],
        "close": record["close"],
        "volume": record["volume"],
    }
    return event


def _feed(bus: MemoryBus, records: list[dict], *, duplicates: int = 1) -> None:
    wire = [_wire_record(record) for record in records]
    for _ in range(duplicates):
        for record in wire:
            bus.publish(TOPIC_RAW, record["entity_id"].encode(), encode_market_event(record))


def _service(bus: MemoryBus, store: EventStore, group: str, *, lateness: int) -> ComputeService:
    return ComputeService(
        bus.consumer(TOPIC_RAW, group),
        MemoryPublisher(bus),
        StoreSink(store),
        StoreSink(store),
        config=StreamConfig(allowed_lateness_us=lateness),
        signal_specs=default_signal_specs(),
        opportunity_specs=default_opportunity_specs(),
    )


def _stream_into(records: list[dict], store: EventStore, group: str, *, duplicates: int = 1):
    bus = MemoryBus()
    _feed(bus, records, duplicates=duplicates)
    service = _service(bus, store, group, lateness=_lateness(records))
    try:
        service.run_until_idle(max_records=128)
    finally:
        service.close()
    return bus


def _digest(store: EventStore) -> tuple[dict[str, float], set[str]]:
    signals = {str(signal["signal_id"]): float(signal["value"]) for signal in store.signals()}
    opportunities = {str(item["opportunity_id"]) for item in store.opportunities()}
    return signals, opportunities


def _assert_same_state(left: EventStore, right: EventStore) -> None:
    left_signals, left_ops = _digest(left)
    right_signals, right_ops = _digest(right)
    assert set(left_signals) == set(right_signals)
    for signal_id, value in left_signals.items():
        assert right_signals[signal_id] == pytest.approx(value, rel=1e-12, abs=1e-12)
    assert left_ops == right_ops


def _bronze_records(tmp_path: Path) -> list[dict]:
    config = _config(tmp_path)
    summary = run_batch_ingestion(SYMBOLS, START, END, config=config, source=SyntheticSource())
    assert summary.errors == []
    records = read_bronze_records(config)
    assert records
    return records


def test_batch_and_stream_produce_identical_serving_state(tmp_path: Path) -> None:
    records = _bronze_records(tmp_path)
    config = _config(tmp_path)
    batch = run_batch_analytics(records, config=config)
    assert batch.signals_written > 0
    assert batch.opportunities_written > 0
    batch_store = load_store(tmp_path)

    stream_store = EventStore()
    _stream_into(records, stream_store, "compute-unify")

    assert stream_store.signals()
    assert stream_store.opportunities()
    _assert_same_state(batch_store, stream_store)


def test_duplicate_delivery_matches_single_delivery(tmp_path: Path) -> None:
    records = _bronze_records(tmp_path)

    single = EventStore()
    _stream_into(records, single, "compute-single")

    duplicated = EventStore()
    _stream_into(records, duplicated, "compute-duplicate", duplicates=3)

    _assert_same_state(single, duplicated)


def test_replay_into_existing_store_is_idempotent(tmp_path: Path) -> None:
    records = _bronze_records(tmp_path)
    lateness = _lateness(records)

    store = EventStore()
    bus = _stream_into(records, store, "compute-replay")
    before = store.snapshot()
    before_signal_ids = {signal["signal_id"] for signal in before["signals"]}
    before_opp_ids = {item["opportunity_id"] for item in before["opportunities"]}
    assert before_signal_ids
    assert before_opp_ids

    # A brand-new consumer group replays the retained topic into the same store.
    replay = _service(bus, store, "compute-replay-2", lateness=lateness)
    try:
        replay.run_until_idle(max_records=128)
    finally:
        replay.close()

    after = store.snapshot()
    assert {signal["signal_id"] for signal in after["signals"]} == before_signal_ids
    assert {item["opportunity_id"] for item in after["opportunities"]} == before_opp_ids

    # Re-running the deterministic batch backfill must not add rows either.
    first = run_batch_analytics(records, config=_config(tmp_path))
    second = run_batch_analytics(records, config=_config(tmp_path))
    assert second.signals_written == first.signals_written
    assert second.opportunities_written == first.opportunities_written
    assert len(load_store(tmp_path).signals()) == first.signals_written
