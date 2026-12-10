"""Execution runners. Stage 2 ships the batch ``RecordStream`` runner."""

from .record_stream import DEFAULT_EVENT_TIME_FIELD, RecordStream

__all__ = ["DEFAULT_EVENT_TIME_FIELD", "RecordStream"]
