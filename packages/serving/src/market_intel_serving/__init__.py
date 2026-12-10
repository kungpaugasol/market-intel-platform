"""Idempotent serving stores, sinks, and read helpers for derived events."""

from .parquet import (
    OPPORTUNITY_PARQUET_SCHEMA,
    SIGNAL_PARQUET_SCHEMA,
    load_store,
    read_opportunities,
    read_records,
    read_signals,
    write_opportunity_records,
    write_signal_records,
)
from .sinks import JsonlSink, OpportunitySink, SignalSink, StoreSink
from .store import EventStore

__all__ = [
    "OPPORTUNITY_PARQUET_SCHEMA",
    "SIGNAL_PARQUET_SCHEMA",
    "EventStore",
    "JsonlSink",
    "OpportunitySink",
    "SignalSink",
    "StoreSink",
    "load_store",
    "read_opportunities",
    "read_records",
    "read_signals",
    "write_opportunity_records",
    "write_signal_records",
]

__version__ = "0.3.0"
