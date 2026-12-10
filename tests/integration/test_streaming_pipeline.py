"""In-memory Kafka-shaped md.raw -> md.signals/md.opportunities integration."""

from __future__ import annotations

import json

import pytest

from market_intel_compute.quant import QuantSpec
from market_intel_compute.signals import OpportunitySpec, SignalSpec
from market_intel_contracts import ids
from market_intel_contracts.serialization import (
    decode_opportunity_event,
    decode_signal_event,
    encode_market_event,
)
from market_intel_ingestion.streaming import (
    TOPIC_LATE,
    TOPIC_OPPORTUNITIES,
    TOPIC_RAW,
    TOPIC_SIGNALS,
    ComputeService,
    MemoryBus,
    MemoryPublisher,
    StreamConfig,
)
from market_intel_serving import EventStore, StoreSink

pytestmark = pytest.mark.integration

BASE_TS = 1_700_000_000_000_000


def _bar_event(entity: str, index: int, close: float) -> dict:
    event_ts = BASE_TS + index * 60_000_000
    return {
        "event_id": ids.event_id(
            source="test",
            entity_id=entity,
            event_type="BAR",
            event_ts_us=event_ts,
            seq=index,
        ),
        "entity_id": entity,
        "entity_type": "EQUITY",
        "event_type": "BAR",
        "event_ts_us": event_ts,
        "ingest_ts_us": event_ts + 1_000,
        "seq": index,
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


def _records() -> list[dict]:
    return [
        _bar_event(entity, index, base + index * 0.5 + offset)
        for entity, base, offset in (
            ("AAPL", 100.0, 0.0),
            ("MSFT", 50.0, 1.0),
            ("NVDA", 200.0, 2.0),
        )
        for index in range(12)
    ]


def _service(
    bus: MemoryBus, store: EventStore, group: str, *, allowed_lateness_us: int = 0
) -> ComputeService:
    return ComputeService(
        bus.consumer(TOPIC_RAW, group),
        MemoryPublisher(bus),
        StoreSink(store),
        StoreSink(store),
        config=StreamConfig(allowed_lateness_us=allowed_lateness_us),
        signal_specs=[
            SignalSpec("momentum", QuantSpec("momentum", 3), model_version="momentum-v1"),
            SignalSpec("zscore", QuantSpec("zscore", 3), model_version="zscore-v1"),
        ],
        opportunity_specs=[
            OpportunitySpec("xsec-momentum", ("momentum",), model_version="rank-v1")
        ],
    )


def test_streaming_service_emits_and_replays_idempotently() -> None:
    bus = MemoryBus()
    for record in _records():
        bus.publish(TOPIC_RAW, record["entity_id"].encode(), encode_market_event(record))

    records = _records()
    latest = max(record["event_ts_us"] for record in records)
    earliest = min(record["event_ts_us"] for record in records)
    store = EventStore()
    service = _service(bus, store, "compute-a", allowed_lateness_us=latest - earliest)
    result = service.run_until_idle()
    assert result.signals
    assert result.opportunities
    assert store.signals()
    assert store.opportunities()

    signal_messages = bus.messages(TOPIC_SIGNALS)
    opportunity_messages = bus.messages(TOPIC_OPPORTUNITIES)
    assert len(signal_messages) >= len(store.signals())
    assert len(opportunity_messages) >= len(store.opportunities())
    decoded = decode_signal_event(signal_messages[-1].value)
    assert decoded["signal_id"] in {record["signal_id"] for record in store.signals()}
    decoded_opp = decode_opportunity_event(opportunity_messages[-1].value)
    assert decoded_opp["opportunity_id"] in {
        record["opportunity_id"] for record in store.opportunities()
    }

    before_signals = len(store.signals())
    before_opportunities = len(store.opportunities())
    replay = _service(bus, store, "compute-b", allowed_lateness_us=latest - earliest)
    replay.run_until_idle()
    assert len(store.signals()) == before_signals
    assert len(store.opportunities()) == before_opportunities
    service.close()
    replay.close()


def test_streaming_late_record_is_dead_lettered() -> None:
    bus = MemoryBus()
    for record in _records():
        bus.publish(TOPIC_RAW, record["entity_id"].encode(), encode_market_event(record))

    store = EventStore()
    service = _service(bus, store, "compute-c")
    service.run_until_idle()

    late = _bar_event("AAPL", 0, 1.0)
    late["event_id"] = ids.event_id(
        source="test",
        entity_id="AAPL",
        event_type="BAR",
        event_ts_us=BASE_TS,
        seq=99,
    )
    late["seq"] = 99
    bus.publish(TOPIC_RAW, b"AAPL", encode_market_event(late))
    result = service.run_once()

    assert result.late
    late_messages = bus.messages(TOPIC_LATE)
    assert late_messages
    payload = json.loads(late_messages[-1].value)
    assert payload["event_id"] == late["event_id"]
    service.close()
