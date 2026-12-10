"""Lean streaming entrypoint: md.raw -> signals/opportunities -> sinks/topics."""

from __future__ import annotations

import argparse
import os
import signal
import sys
from pathlib import Path

from market_intel_ingestion.streaming import (
    TOPIC_OPPORTUNITIES,
    TOPIC_RAW,
    TOPIC_SIGNALS,
    ComputeService,
    StreamConfig,
)
from market_intel_serving import JsonlSink


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stage 3 streaming compute service")
    parser.add_argument(
        "--brokers",
        default=os.getenv("COMPUTE_KAFKA_BROKERS", ""),
        help="Comma-separated Kafka brokers (empty = no-op)",
    )
    parser.add_argument("--group", default=os.getenv("COMPUTE_KAFKA_GROUP", "md-compute"))
    parser.add_argument("--raw-topic", default=os.getenv("COMPUTE_RAW_TOPIC", TOPIC_RAW))
    parser.add_argument("--signal-topic", default=os.getenv("COMPUTE_SIGNAL_TOPIC", TOPIC_SIGNALS))
    parser.add_argument(
        "--opportunity-topic",
        default=os.getenv("COMPUTE_OPPORTUNITY_TOPIC", TOPIC_OPPORTUNITIES),
    )
    parser.add_argument(
        "--allowed-lateness-us",
        type=int,
        default=int(os.getenv("COMPUTE_ALLOWED_LATENESS_US", "0")),
    )
    parser.add_argument("--output-dir", default=os.getenv("COMPUTE_OUTPUT_DIR", "data/serving"))
    parser.add_argument("--max-records", type=int, default=100)
    parser.add_argument("--max-batches", type=int, default=1000)
    parser.add_argument("--once", action="store_true", help="Drain once and exit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    brokers = [broker.strip() for broker in args.brokers.split(",") if broker.strip()]
    if not brokers:
        print("compute-service: no brokers configured; nothing to consume", file=sys.stderr)
        return 0

    from market_intel_ingestion.streaming.kafka import consumer, publisher

    output = Path(args.output_dir)
    config = StreamConfig(
        raw_topic=args.raw_topic,
        signal_topic=args.signal_topic,
        opportunity_topic=args.opportunity_topic,
        allowed_lateness_us=args.allowed_lateness_us,
    )
    service = ComputeService(
        consumer(brokers, args.raw_topic, args.group),
        publisher(brokers),
        JsonlSink(output / "signals.jsonl", "signals"),
        JsonlSink(output / "opportunities.jsonl", "opportunities"),
        config=config,
    )

    stop = False

    def _handle(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    try:
        if args.once:
            result = service.run_until_idle(args.max_records, args.max_batches)
            print(
                f"signals={len(result.signals)} opportunities={len(result.opportunities)} "
                f"late={len(result.late)} decode_errors={service.decode_errors}"
            )
            return 0
        while not stop:
            service.run_once(args.max_records)
        service.flush()
    finally:
        service.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
