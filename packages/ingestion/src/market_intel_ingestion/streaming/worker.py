"""Lean Kafka-shaped compute service over the shared quant pipeline."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_compute.signals import OpportunitySpec, SignalSpec
from market_intel_compute.streaming import ProcessResult, StreamProcessor
from market_intel_contracts.serialization import (
    decode_market_event,
    encode_opportunity_event,
    encode_signal_event,
)
from market_intel_serving import OpportunitySink, SignalSink

from .bus import (
    TOPIC_LATE,
    TOPIC_OPPORTUNITIES,
    TOPIC_RAW,
    TOPIC_SIGNALS,
    Message,
    RecordConsumer,
    RecordPublisher,
)

__all__ = ["ComputeService", "StreamConfig"]


@dataclass
class StreamConfig:
    raw_topic: str = TOPIC_RAW
    signal_topic: str = TOPIC_SIGNALS
    opportunity_topic: str = TOPIC_OPPORTUNITIES
    late_topic: str = TOPIC_LATE
    allowed_lateness_us: int = 0


class ComputeService:
    def __init__(
        self,
        consumer: RecordConsumer,
        publisher: RecordPublisher,
        signal_sink: SignalSink,
        opportunity_sink: OpportunitySink,
        *,
        config: StreamConfig | None = None,
        signal_specs: Sequence[SignalSpec] | None = None,
        opportunity_specs: Sequence[OpportunitySpec] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.consumer = consumer
        self.publisher = publisher
        self.signal_sink = signal_sink
        self.opportunity_sink = opportunity_sink
        self.config = config or StreamConfig()
        self.logger = logger or logging.getLogger("market_intel_ingestion.streaming")
        self.processor = StreamProcessor(
            tuple(signal_specs) if signal_specs is not None else default_signal_specs(),
            tuple(opportunity_specs)
            if opportunity_specs is not None
            else default_opportunity_specs(),
            allowed_lateness_us=self.config.allowed_lateness_us,
        )
        self.decode_errors = 0

    def process_messages(self, messages: list[Message]) -> ProcessResult:
        records: list[dict[str, Any]] = []
        for message in messages:
            try:
                records.append(decode_market_event(message.value))
            except Exception as exc:  # noqa: BLE001 - poison pills must not block the stream
                self.decode_errors += 1
                self.logger.warning("dead-lettering undecodable record: %s", exc)
                self.publisher.publish(self.config.late_topic, message.key, message.value)

        result = self.processor.observe(records)
        self._emit(result)
        self.consumer.commit(messages)
        return result

    def run_once(self, max_records: int = 100) -> ProcessResult:
        messages = self.consumer.poll(max_records)
        if not messages:
            return ProcessResult()
        return self.process_messages(messages)

    def flush(self) -> ProcessResult:
        result = self.processor.flush()
        self._emit(result)
        return result

    def run_until_idle(self, max_records: int = 100, max_batches: int = 1000) -> ProcessResult:
        total = ProcessResult()
        for _ in range(max_batches):
            result = self.run_once(max_records)
            total.signals.extend(result.signals)
            total.opportunities.extend(result.opportunities)
            total.late.extend(result.late)
            if not result:
                break
        flushed = self.flush()
        total.signals.extend(flushed.signals)
        total.opportunities.extend(flushed.opportunities)
        total.late.extend(flushed.late)
        return total

    def _emit(self, result: ProcessResult) -> None:
        if result.signals:
            self.signal_sink.write_signals(result.signals)
            for signal in result.signals:
                self.publisher.publish(
                    self.config.signal_topic,
                    str(signal["entity_id"]).encode(),
                    encode_signal_event(signal),
                )
        if result.opportunities:
            self.opportunity_sink.write_opportunities(result.opportunities)
            for opportunity in result.opportunities:
                self.publisher.publish(
                    self.config.opportunity_topic,
                    str(opportunity["subject"]).encode(),
                    encode_opportunity_event(opportunity),
                )
        for record in result.late:
            self.publisher.publish(
                self.config.late_topic,
                str(record.get("event_id", "")).encode(),
                json.dumps(record, sort_keys=True, default=str).encode(),
            )

    def close(self) -> None:
        self.consumer.close()
        self.publisher.close()
