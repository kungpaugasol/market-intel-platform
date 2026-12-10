"""Failure scenarios across the streaming path.

Covers late data past the watermark, poison pills, and downstream sink outages.
The invariant under test is at-least-once delivery with idempotent contract IDs:
a failed sink must prevent the offset commit, and a retry must converge on the
same serving state without duplicates or loss.
"""

from __future__ import annotations

import json

import pytest

from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_contracts import ids
from market_intel_contracts.serialization import encode_market_event
from market_intel_ingestion.streaming import (
    TOPIC_LATE,
    TOPIC_RAW,
    ComputeService,
    MemoryBus,
    MemoryPublisher,
    StreamConfig,
)
from market_intel_serving import EventStore, StoreSink

pytestmark = pytest.mark.integration

BASE_TS = 1_700_000_000_000_000
ENTITIES = (("AAPL", 100.0, 0.0), ("MSFT", 50.0, 1.0), ("NVDA", 200.0, 2.0))


def _bar(entity: str, index: int, close: float, *, seq: int | None = None) -> dict:
    event_ts = BASE_TS + index * 60_000_000
    sequence = index if seq is None else seq
    return {
        "event_id": ids.event_id(
            source="test",
            entity_id=entity,
            event_type="BAR",
            event_ts_us=event_ts,
            seq=sequence,
        ),
        "entity_id": entity,
        "entity_type": "EQUITY",
        "event_type": "BAR",
        "event_ts_us": event_ts,
        "ingest_ts_us": event_ts + 1_000,
        "seq": sequence,
        "source": "test",
        "schema_version": "1.0",
        "payload": {
            "interval": "1d",
            "bar_start_ts_us": event_ts,
            "open": close,
            "high": close + 1.0,
            "low": close - 1.0,
            "close": close,
            "volume": 1_000.0 + index,
        },
    }


def _records(count: int = 12) -> list[dict]:
    return [
        _bar(entity, index, base + index * 0.5 + offset)
        for entity, base, offset in ENTITIES
        for index in range(count)
    ]


def _publish(bus: MemoryBus, records: list[dict]) -> None:
    for record in records:
        bus.publish(TOPIC_RAW, record["entity_id"].encode(), encode_market_event(record))


def _service(
    bus: MemoryBus,
    store: EventStore,
    group: str,
    *,
    lateness: int,
    signal_sink=None,
    opportunity_sink=None,
) -> ComputeService:
    return ComputeService(
        bus.consumer(TOPIC_RAW, group),
        MemoryPublisher(bus),
        signal_sink or StoreSink(store),
        opportunity_sink or StoreSink(store),
        config=StreamConfig(allowed_lateness_us=lateness),
        signal_specs=default_signal_specs(),
        opportunity_specs=default_opportunity_specs(),
    )


def _state(store: EventStore) -> tuple[dict[str, float], set[str]]:
    signals = {str(signal["signal_id"]): float(signal["value"]) for signal in store.signals()}
    opportunities = {str(item["opportunity_id"]) for item in store.opportunities()}
    return signals, opportunities


def _assert_same_state(left: EventStore, right: EventStore) -> None:
    left_signals, left_ops = _state(left)
    right_signals, right_ops = _state(right)
    assert left_signals
    assert set(left_signals) == set(right_signals)
    for signal_id, value in left_signals.items():
        assert right_signals[signal_id] == pytest.approx(value, rel=1e-12, abs=1e-12)
    assert left_ops == right_ops


def test_late_record_past_watermark_is_dead_lettered_and_not_applied() -> None:
    bus = MemoryBus()
    records = _records()
    _publish(bus, records)

    lateness = max(record["event_ts_us"] for record in records) - min(
        record["event_ts_us"] for record in records
    )
    store = EventStore()
    service = _service(bus, store, "compute-late", lateness=lateness)
    service.run_until_idle(max_records=128)
    before = _state(store)
    assert before[0]

    # A new event_id at an ancient timestamp is below the current watermark.
    stale = _bar("AAPL", -1, 1.0, seq=999)
    bus.publish(TOPIC_RAW, b"AAPL", encode_market_event(stale))
    result = service.run_once(max_records=128)

    assert [record["event_id"] for record in result.late] == [stale["event_id"]]
    assert _state(store) == before
    late_messages = bus.messages(TOPIC_LATE)
    assert late_messages
    assert json.loads(late_messages[-1].value)["event_id"] == stale["event_id"]
    service.close()


def test_poison_pill_is_dead_lettered_without_blocking_healthy_events() -> None:
    bus = MemoryBus()
    records = _records()
    _publish(bus, records)
    poison = b"\x00\xffnot-a-market-event"
    bus.publish(TOPIC_RAW, b"poison", poison)

    store = EventStore()
    service = _service(bus, store, "compute-poison", lateness=10**12)
    try:
        service.run_until_idle(max_records=128)
    finally:
        service.close()

    assert service.decode_errors == 1
    assert any(message.value == poison for message in bus.messages(TOPIC_LATE))
    assert store.signals()


class FlakySignalSink:
    """Writes one record, then fails so the service never commits its offset."""

    def __init__(self, store: EventStore, write_before_failure: int = 1) -> None:
        self.inner = StoreSink(store)
        self.remaining = write_before_failure
        self.failures = 0

    def write_signals(self, records) -> int:
        records = list(records)
        if self.remaining <= 0:
            self.failures += 1
            raise RuntimeError("downstream unavailable")
        head = records[: self.remaining]
        self.inner.write_signals(head)
        self.remaining -= len(head)
        self.failures += 1
        raise RuntimeError("downstream unavailable")


def test_sink_failure_defers_commit_and_retry_recovers_without_loss() -> None:
    records = _records()
    lateness = max(record["event_ts_us"] for record in records) - min(
        record["event_ts_us"] for record in records
    )

    # Reference: a single clean pass over the same topic.
    clean_bus = MemoryBus()
    _publish(clean_bus, records)
    clean_store = EventStore()
    clean = _service(clean_bus, clean_store, "compute-clean", lateness=lateness)
    clean.run_until_idle(max_records=128)
    clean.close()
    assert clean_store.signals()

    bus = MemoryBus()
    _publish(bus, records)

    degraded_store = EventStore()
    flaky = FlakySignalSink(degraded_store, write_before_failure=1)
    degraded = _service(
        bus,
        degraded_store,
        "compute-degraded",
        lateness=lateness,
        signal_sink=flaky,
    )
    with pytest.raises(RuntimeError, match="downstream unavailable"):
        degraded.run_once(max_records=10_000)
    degraded.close()
    assert flaky.failures == 1
    # The partial write happened but the offset was not committed.
    assert len(degraded_store.signals()) == 1

    # A same-group restart resumes from the uncommitted offset and converges.
    recovered_store = degraded_store
    recovered = _service(bus, recovered_store, "compute-degraded", lateness=lateness)
    try:
        recovered.run_until_idle(max_records=128)
    finally:
        recovered.close()

    _assert_same_state(clean_store, recovered_store)
