"""Transport abstractions plus a deterministic in-memory topic bus.

The production adapter lives in :mod:`.kafka`; tests and local e2e runs use the
memory bus. Both implement the same tiny protocol, keeping the compute service
independent of an infrastructure client.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

__all__ = [
    "MemoryBus",
    "MemoryConsumer",
    "MemoryPublisher",
    "Message",
    "RecordConsumer",
    "RecordPublisher",
    "TOPIC_LATE",
    "TOPIC_OPPORTUNITIES",
    "TOPIC_RAW",
    "TOPIC_SIGNALS",
]

TOPIC_RAW = "md.raw"
TOPIC_SIGNALS = "md.signals"
TOPIC_OPPORTUNITIES = "md.opportunities"
TOPIC_LATE = "md.late"


@dataclass(frozen=True)
class Message:
    topic: str
    key: bytes
    value: bytes
    offset: int
    partition: int = 0


@runtime_checkable
class RecordConsumer(Protocol):
    def poll(self, max_records: int = 100) -> list[Message]: ...
    def commit(self, messages: list[Message]) -> None: ...
    def close(self) -> None: ...


@runtime_checkable
class RecordPublisher(Protocol):
    def publish(self, topic: str, key: bytes, value: bytes) -> None: ...
    def close(self) -> None: ...


@dataclass
class _Topic:
    messages: list[Message] = field(default_factory=list)


class MemoryBus:
    """An append-only in-memory Kafka stand-in with group offsets."""

    def __init__(self) -> None:
        self._topics: dict[str, _Topic] = defaultdict(_Topic)
        self._offsets: dict[tuple[str, str], int] = {}

    def publish(self, topic: str, key: bytes, value: bytes) -> None:
        data = self._topics[topic].messages
        data.append(Message(topic=topic, key=key, value=value, offset=len(data)))

    def consumer(self, topic: str, group: str) -> MemoryConsumer:
        return MemoryConsumer(self, topic, group)

    def messages(self, topic: str) -> list[Message]:
        return list(self._topics[topic].messages)

    def _position(self, topic: str, group: str) -> int:
        return self._offsets.get((topic, group), 0)

    def _commit(self, topic: str, group: str, position: int) -> None:
        self._offsets[(topic, group)] = max(self._position(topic, group), position)


class MemoryConsumer:
    def __init__(self, bus: MemoryBus, topic: str, group: str) -> None:
        self._bus = bus
        self._topic = topic
        self._group = group
        self._position = bus._position(topic, group)

    def poll(self, max_records: int = 100) -> list[Message]:
        if max_records < 0:
            raise ValueError("max_records must be non-negative")
        messages = self._bus.messages(self._topic)
        return messages[self._position : self._position + max_records]

    def commit(self, messages: list[Message]) -> None:
        if not messages:
            return
        position = max(message.offset for message in messages) + 1
        self._position = position
        self._bus._commit(self._topic, self._group, position)

    def close(self) -> None:
        return None


class MemoryPublisher:
    def __init__(self, bus: MemoryBus) -> None:
        self._bus = bus

    def publish(self, topic: str, key: bytes, value: bytes) -> None:
        self._bus.publish(topic, key, value)

    def close(self) -> None:
        return None
