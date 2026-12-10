"""Idempotent sink interfaces and a small append-only JSONL implementation."""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from .store import EventStore

__all__ = [
    "JsonlSink",
    "OpportunitySink",
    "SignalSink",
    "StoreSink",
]

Record = dict[str, Any]


@runtime_checkable
class SignalSink(Protocol):
    def write_signals(self, records: Iterable[Record]) -> int: ...


@runtime_checkable
class OpportunitySink(Protocol):
    def write_opportunities(self, records: Iterable[Record]) -> int: ...


class StoreSink:
    """Adapter exposing an :class:`EventStore` through the sink protocols."""

    def __init__(self, store: EventStore | None = None) -> None:
        self.store = store if store is not None else EventStore()

    def write_signals(self, records: Iterable[Record]) -> int:
        return self.store.upsert_signals(records)

    def write_opportunities(self, records: Iterable[Record]) -> int:
        return self.store.upsert_opportunities(records)


class JsonlSink:
    """Append-only sink whose replay path is idempotent by contract ID.

    The file is the durable log; the in-memory :class:`EventStore` decides which
    records are new or newer before anything is appended.
    """

    def __init__(self, path: str | Path, kind: str) -> None:
        if kind not in {"signals", "opportunities"}:
            raise ValueError("kind must be 'signals' or 'opportunities'")
        self.path = Path(path)
        self.kind = kind
        self.store = EventStore()
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        with self.path.open(encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                record = json.loads(line)
                self._upsert(record)

    def _upsert(self, record: Record) -> bool:
        if self.kind == "signals":
            return self.store.upsert_signal(record)
        return self.store.upsert_opportunity(record)

    def _write(self, records: Iterable[Record]) -> int:
        changed: list[Record] = []
        for record in records:
            if self._upsert(record):
                changed.append(record)
        if not changed:
            return 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as handle:
            for record in changed:
                handle.write(json.dumps(record, sort_keys=True, separators=(",", ":")))
                handle.write("\n")
        return len(changed)

    def write_signals(self, records: Iterable[Record]) -> int:
        if self.kind != "signals":
            raise ValueError("this sink only accepts opportunities")
        return self._write(records)

    def write_opportunities(self, records: Iterable[Record]) -> int:
        if self.kind != "opportunities":
            raise ValueError("this sink only accepts signals")
        return self._write(records)
