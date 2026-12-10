"""Optional confluent-kafka adapter.

Importing this module is safe without Kafka installed; :func:`consumer` and
:func:`publisher` raise a clear error only when used. Keeping the adapter thin
avoids pulling a broker client into every local test run.
"""

from __future__ import annotations

from typing import Any

from .bus import Message, RecordConsumer, RecordPublisher

__all__ = ["KafkaConsumer", "KafkaPublisher", "consumer", "publisher"]


def _confluent() -> Any:
    try:
        import confluent_kafka
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise RuntimeError(
            "confluent-kafka is required for real Kafka transport; "
            "install it or use the in-memory bus"
        ) from exc
    return confluent_kafka


class KafkaConsumer:
    def __init__(self, client: Any, topic: str) -> None:
        self._client = client
        self._topic = topic

    def poll(self, max_records: int = 100) -> list[Message]:
        raw = self._client.consume(num_messages=max_records, timeout=1.0) or []
        messages: list[Message] = []
        for item in raw:
            if item is None or item.error():
                continue
            messages.append(
                Message(
                    topic=item.topic(),
                    key=item.key() or b"",
                    value=item.value() or b"",
                    offset=item.offset(),
                    partition=item.partition(),
                )
            )
        return messages

    def commit(self, messages: list[Message]) -> None:
        if not messages:
            return
        offsets = [
            {"topic": m.topic, "partition": m.partition, "offset": m.offset + 1} for m in messages
        ]
        self._client.commit(offsets=offsets, asynchronous=False)

    def close(self) -> None:
        self._client.close()


class KafkaPublisher:
    def __init__(self, client: Any) -> None:
        self._client = client

    def publish(self, topic: str, key: bytes, value: bytes) -> None:
        self._client.produce(topic, key=key, value=value)
        self._client.poll(0)

    def close(self) -> None:
        self._client.flush()


def consumer(brokers: list[str], topic: str, group: str) -> RecordConsumer:
    confluent = _confluent()
    client = confluent.Consumer(
        {
            "bootstrap.servers": ",".join(brokers),
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    client.subscribe([topic])
    return KafkaConsumer(client, topic)


def publisher(brokers: list[str]) -> RecordPublisher:
    confluent = _confluent()
    return KafkaPublisher(confluent.Producer({"bootstrap.servers": ",".join(brokers)}))
