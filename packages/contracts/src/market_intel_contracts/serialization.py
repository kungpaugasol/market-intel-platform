"""Protobuf wire helpers shared by the Go and Python planes.

The generated bindings live under ``packages/contracts/gen/python`` and are not
installed as part of the wheel. They are loaded lazily from the source tree so
the compute service can consume Go-produced ``MarketEvent`` bytes and emit
``SignalEvent`` / ``OpportunityEvent`` bytes without adding a second schema.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

__all__ = [
    "decode_market_event",
    "decode_opportunity_event",
    "decode_signal_event",
    "encode_market_event",
    "encode_opportunity_event",
    "encode_signal_event",
]

_GEN_PYTHON = Path(__file__).resolve().parents[2] / "gen" / "python"


def _pb():
    location = str(_GEN_PYTHON)
    if location not in sys.path:
        sys.path.insert(0, location)
    from market_intel.v1 import contracts_pb2

    return contracts_pb2


def _enum_name(value: str, prefix: str) -> str:
    return value.removeprefix(prefix)


def decode_market_event(data: bytes) -> dict[str, Any]:
    """Decode a Go-produced ``MarketEvent`` protobuf into a plain record."""
    pb = _pb()
    event = pb.MarketEvent()
    event.ParseFromString(data)

    record: dict[str, Any] = {
        "event_id": event.event_id,
        "entity_id": event.entity_id,
        "entity_type": _enum_name(pb.EntityType.Name(event.entity_type), "ENTITY_TYPE_"),
        "event_type": _enum_name(pb.EventType.Name(event.event_type), "EVENT_TYPE_"),
        "event_ts_us": event.event_ts_us,
        "ingest_ts_us": event.ingest_ts_us,
        "seq": event.seq,
        "source": event.source,
        "schema_version": event.schema_version,
        "payload": None,
    }
    payload = event.WhichOneof("payload")
    if payload == "trade":
        record["payload"] = {
            "price": event.trade.price,
            "quantity": event.trade.quantity,
            "side": _enum_name(pb.EventSide.Name(event.trade.side), "EVENT_SIDE_"),
        }
    elif payload == "quote":
        record["payload"] = {
            "bid_price": event.quote.bid_price,
            "ask_price": event.quote.ask_price,
            "bid_quantity": event.quote.bid_quantity,
            "ask_quantity": event.quote.ask_quantity,
        }
    elif payload == "bar":
        record["payload"] = {
            "interval": event.bar.interval,
            "bar_start_ts_us": event.bar.bar_start_ts_us,
            "open": event.bar.open,
            "high": event.bar.high,
            "low": event.bar.low,
            "close": event.bar.close,
            "volume": event.bar.volume,
        }
    return record


def encode_market_event(record: dict[str, Any]) -> bytes:
    """Encode a plain market record to the canonical protobuf (tests/backfills)."""
    pb = _pb()
    message = pb.MarketEvent(
        event_id=record.get("event_id", ""),
        entity_id=record["entity_id"],
        entity_type=pb.EntityType.Value("ENTITY_TYPE_" + str(record.get("entity_type", "EQUITY"))),
        event_type=pb.EventType.Value("EVENT_TYPE_" + str(record["event_type"])),
        event_ts_us=int(record["event_ts_us"]),
        ingest_ts_us=int(record.get("ingest_ts_us", record["event_ts_us"])),
        seq=int(record.get("seq", 0)),
        source=record.get("source", ""),
        schema_version=record.get("schema_version", "1.0"),
    )
    payload = record.get("payload") or {}
    if record["event_type"] == "TRADE":
        message.trade.price = float(payload["price"])
        message.trade.quantity = int(payload.get("quantity", 0))
        message.trade.side = pb.EventSide.Value(
            "EVENT_SIDE_" + str(payload.get("side", "UNSPECIFIED"))
        )
    elif record["event_type"] == "QUOTE":
        message.quote.bid_price = float(payload["bid_price"])
        message.quote.ask_price = float(payload["ask_price"])
        message.quote.bid_quantity = int(payload.get("bid_quantity", 0))
        message.quote.ask_quantity = int(payload.get("ask_quantity", 0))
    elif record["event_type"] == "BAR":
        message.bar.interval = str(payload.get("interval", "1d"))
        message.bar.bar_start_ts_us = int(payload.get("bar_start_ts_us", record["event_ts_us"]))
        message.bar.open = float(payload["open"])
        message.bar.high = float(payload["high"])
        message.bar.low = float(payload["low"])
        message.bar.close = float(payload["close"])
        message.bar.volume = float(payload.get("volume", 0.0))
    return message.SerializeToString(deterministic=True)


def encode_signal_event(record: dict[str, Any]) -> bytes:
    pb = _pb()
    message = pb.SignalEvent(
        signal_id=record["signal_id"],
        entity_id=record["entity_id"],
        signal_type=record["signal_type"],
        value=float(record["value"]),
        confidence=float(record["confidence"]),
        window_start_ts_us=int(record["window_start_ts_us"]),
        window_end_ts_us=int(record["window_end_ts_us"]),
        computed_ts_us=int(record["computed_ts_us"]),
        model_version=record["model_version"],
        upstream_event_ids=list(record.get("upstream_event_ids", ())),
        schema_version=record["schema_version"],
        metadata=dict(record.get("metadata", {})),
        watermark_us=int(record.get("watermark_us", record["window_end_ts_us"])),
    )
    return message.SerializeToString(deterministic=True)


def decode_signal_event(data: bytes) -> dict[str, Any]:
    pb = _pb()
    message = pb.SignalEvent()
    message.ParseFromString(data)
    return {
        "signal_id": message.signal_id,
        "entity_id": message.entity_id,
        "signal_type": message.signal_type,
        "value": message.value,
        "confidence": message.confidence,
        "window_start_ts_us": message.window_start_ts_us,
        "window_end_ts_us": message.window_end_ts_us,
        "computed_ts_us": message.computed_ts_us,
        "model_version": message.model_version,
        "upstream_event_ids": list(message.upstream_event_ids),
        "schema_version": message.schema_version,
        "metadata": dict(message.metadata),
        "watermark_us": message.watermark_us,
    }


def encode_opportunity_event(record: dict[str, Any]) -> bytes:
    pb = _pb()
    message = pb.OpportunityEvent(
        opportunity_id=record["opportunity_id"],
        subject=record["subject"],
        ranking_score=float(record["ranking_score"]),
        horizon=record["horizon"],
        signal_ids=list(record.get("signal_ids", ())),
        rationale=record.get("rationale", ""),
        computed_ts_us=int(record["computed_ts_us"]),
        model_version=record["model_version"],
        schema_version=record["schema_version"],
        strategy=record["strategy"],
        metadata=dict(record.get("metadata", {})),
        window_start_ts_us=int(record.get("window_start_ts_us", record["computed_ts_us"])),
        window_end_ts_us=int(record.get("window_end_ts_us", record["computed_ts_us"])),
        watermark_us=int(record.get("watermark_us", record["computed_ts_us"])),
    )
    return message.SerializeToString(deterministic=True)


def decode_opportunity_event(data: bytes) -> dict[str, Any]:
    pb = _pb()
    message = pb.OpportunityEvent()
    message.ParseFromString(data)
    return {
        "opportunity_id": message.opportunity_id,
        "subject": message.subject,
        "ranking_score": message.ranking_score,
        "horizon": message.horizon,
        "signal_ids": list(message.signal_ids),
        "rationale": message.rationale,
        "computed_ts_us": message.computed_ts_us,
        "model_version": message.model_version,
        "schema_version": message.schema_version,
        "strategy": message.strategy,
        "metadata": dict(message.metadata),
        "window_start_ts_us": message.window_start_ts_us,
        "window_end_ts_us": message.window_end_ts_us,
        "watermark_us": message.watermark_us,
    }
