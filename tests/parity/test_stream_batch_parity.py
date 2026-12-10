"""Stream-vs-batch parity on identical inputs and watermarks.

Documented tolerance: relative ``1e-12`` and absolute ``1e-12``. The two paths
call the same pure operators on the same trailing windows, so the expected
difference is zero; the tolerance only guards platform libm differences.
"""

from __future__ import annotations

import math
import random

import pytest

from market_intel_compute.quant import QuantSpec
from market_intel_compute.signals import (
    OpportunitySpec,
    SignalSpec,
    compute_pipeline,
)
from market_intel_compute.streaming import StreamProcessor

RTOL = 1e-12
ATOL = 1e-12


def _records() -> list[dict]:
    records: list[dict] = []
    for entity, base in (("AAPL", 100.0), ("MSFT", 50.0), ("NVDA", 200.0)):
        for i in range(40):
            wave = math.sin(i / 3.0) * 2.0
            close = base + wave + i * 0.25
            records.append(
                {
                    "event_id": f"{entity}-{i}",
                    "entity_id": entity,
                    "event_ts_us": 1_000_000 + i * 1_000,
                    "seq": i,
                    "ingest_ts_us": 2_000_000 + i,
                    "close": close,
                    "volume": 1_000.0 + i * 7.0 + (10.0 if entity == "NVDA" else 0.0),
                }
            )
    records.sort(key=lambda record: (record["event_ts_us"], record["entity_id"]))
    return records


def _specs() -> list[SignalSpec]:
    return [
        SignalSpec("returns", QuantSpec("returns", 1), model_version="returns-v1"),
        SignalSpec("volatility", QuantSpec("volatility", 5), model_version="vol-v1"),
        SignalSpec("momentum", QuantSpec("momentum", 5), model_version="mom-v1"),
        SignalSpec("zscore", QuantSpec("zscore", 5), model_version="z-v1"),
        SignalSpec(
            "correlation",
            QuantSpec("correlation", 5, secondary_field="volume"),
            model_version="corr-v1",
        ),
        SignalSpec(
            "average",
            QuantSpec("aggregate", 3, aggregate="mean"),
            model_version="avg-v1",
        ),
    ]


def _opportunity_specs() -> list[OpportunitySpec]:
    return [
        OpportunitySpec("xsec-momentum", ("momentum",), model_version="rank-v1"),
        OpportunitySpec(
            "xsec-blend",
            ("momentum", "zscore"),
            model_version="rank-v1",
            horizon="5d",
        ),
    ]


def _index(records: list[dict], key: str) -> dict[str, dict]:
    return {record[key]: record for record in records}


def _assert_signal_parity(batch: list[dict], stream: list[dict]) -> None:
    batch_by_id = _index(batch, "signal_id")
    stream_by_id = _index(stream, "signal_id")
    assert set(batch_by_id) == set(stream_by_id)
    for signal_id, expected in batch_by_id.items():
        actual = stream_by_id[signal_id]
        assert actual["value"] == pytest.approx(expected["value"], rel=RTOL, abs=ATOL)
        assert actual["confidence"] == pytest.approx(expected["confidence"], rel=RTOL, abs=ATOL)
        assert actual["window_start_ts_us"] == expected["window_start_ts_us"]
        assert actual["window_end_ts_us"] == expected["window_end_ts_us"]
        assert actual["upstream_event_ids"] == expected["upstream_event_ids"]
        assert actual["metadata"] == expected["metadata"]
        assert actual["model_version"] == expected["model_version"]


def _assert_opportunity_parity(batch: list[dict], stream: list[dict]) -> None:
    batch_by_id = _index(batch, "opportunity_id")
    stream_by_id = _index(stream, "opportunity_id")
    assert set(batch_by_id) == set(stream_by_id)
    for opportunity_id, expected in batch_by_id.items():
        actual = stream_by_id[opportunity_id]
        assert actual["ranking_score"] == pytest.approx(
            expected["ranking_score"], rel=RTOL, abs=ATOL
        )
        assert actual["signal_ids"] == expected["signal_ids"]
        assert actual["window_start_ts_us"] == expected["window_start_ts_us"]
        assert actual["window_end_ts_us"] == expected["window_end_ts_us"]
        assert actual["rationale"] == expected["rationale"]


@pytest.mark.parametrize("watermark", [0, 1_010_000, 1_020_000, 1_035_000])
def test_single_microbatch_matches_batch(watermark: int) -> None:
    records = _records()
    specs = _specs()
    opportunities = _opportunity_specs()

    batch_signals, batch_opps = compute_pipeline(
        records, specs, opportunities, watermark_us=watermark
    )
    latest = max(record["event_ts_us"] for record in records)
    stream = StreamProcessor(
        specs,
        opportunities,
        allowed_lateness_us=latest - watermark,
    )
    emitted = stream.observe(records)
    follow = stream.flush()
    emitted.signals.extend(follow.signals)
    emitted.opportunities.extend(follow.opportunities)

    _assert_signal_parity(batch_signals, emitted.signals)
    _assert_opportunity_parity(batch_opps, emitted.opportunities)


def test_chunked_stream_matches_batch_without_late_data() -> None:
    records = _records()
    specs = _specs()
    opportunities = _opportunity_specs()
    batch_signals, batch_opps = compute_pipeline(records, specs, opportunities, watermark_us=0)

    latest = max(record["event_ts_us"] for record in records)
    earliest = min(record["event_ts_us"] for record in records)
    stream = StreamProcessor(specs, opportunities, allowed_lateness_us=latest - earliest)
    stream_signals: list[dict] = []
    stream_opps: list[dict] = []
    for start in range(0, len(records), 17):
        result = stream.observe(records[start : start + 17])
        stream_signals.extend(result.signals)
        stream_opps.extend(result.opportunities)
    flushed = stream.flush()
    stream_signals.extend(flushed.signals)
    stream_opps.extend(flushed.opportunities)

    _assert_signal_parity(batch_signals, stream_signals)
    _assert_opportunity_parity(
        batch_opps,
        list(_index(stream_opps, "opportunity_id").values()),
    )


def _shuffled(records: list[dict], seed: int) -> list[dict]:
    shuffled = list(records)
    random.Random(seed).shuffle(shuffled)
    return shuffled


def _stream_all(
    stream: StreamProcessor, records: list[dict], *, chunk_size: int = 13
) -> tuple[list[dict], list[dict], list[dict]]:
    signals: list[dict] = []
    opportunities: list[dict] = []
    late: list[dict] = []
    for start in range(0, len(records), chunk_size):
        result = stream.observe(records[start : start + chunk_size])
        signals.extend(result.signals)
        opportunities.extend(result.opportunities)
        late.extend(result.late)
    flushed = stream.flush()
    signals.extend(flushed.signals)
    opportunities.extend(flushed.opportunities)
    late.extend(flushed.late)
    return signals, opportunities, late


def test_out_of_order_arrivals_match_batch() -> None:
    records = _records()
    specs = _specs()
    opportunity_specs = _opportunity_specs()
    batch_signals, batch_opps = compute_pipeline(records, specs, opportunity_specs, watermark_us=0)

    latest = max(record["event_ts_us"] for record in records)
    earliest = min(record["event_ts_us"] for record in records)
    stream = StreamProcessor(specs, opportunity_specs, allowed_lateness_us=latest - earliest)
    stream_signals, stream_opps, _late = _stream_all(stream, _shuffled(records, seed=5))

    _assert_signal_parity(batch_signals, stream_signals)
    _assert_opportunity_parity(
        batch_opps,
        list(_index(stream_opps, "opportunity_id").values()),
    )


def test_late_events_beyond_watermark_match_batch() -> None:
    records = _records()
    specs = _specs()
    opportunity_specs = _opportunity_specs()
    latest = max(record["event_ts_us"] for record in records)
    watermark = latest - 5_000
    expected_late = {record["event_id"] for record in records if record["event_ts_us"] < watermark}
    assert expected_late, "fixture must contain events beyond the watermark"

    batch_signals, batch_opps = compute_pipeline(
        records, specs, opportunity_specs, watermark_us=watermark
    )
    stream = StreamProcessor(specs, opportunity_specs, allowed_lateness_us=latest - watermark)
    # One micro-batch fixes the watermark before evaluation so late events cannot
    # be emitted early and then silently retained.
    emitted = stream.observe(_shuffled(records, seed=9))
    follow = stream.flush()
    emitted.signals.extend(follow.signals)
    emitted.opportunities.extend(follow.opportunities)
    emitted.late.extend(follow.late)

    assert {record["event_id"] for record in emitted.late} == expected_late
    _assert_signal_parity(batch_signals, emitted.signals)
    _assert_opportunity_parity(batch_opps, emitted.opportunities)


def test_duplicate_replays_emit_nothing_new_with_opportunities() -> None:
    records = _records()
    specs = _specs()
    opportunity_specs = _opportunity_specs()
    latest = max(record["event_ts_us"] for record in records)
    earliest = min(record["event_ts_us"] for record in records)
    stream = StreamProcessor(specs, opportunity_specs, allowed_lateness_us=latest - earliest)

    first_signals, first_opps, _ = _stream_all(stream, records)
    assert first_signals
    assert first_opps
    replay_signals, replay_opps, _ = _stream_all(stream, records)
    assert replay_signals == []
    assert replay_opps == []

    batch_signals, batch_opps = compute_pipeline(records, specs, opportunity_specs, watermark_us=0)
    _assert_signal_parity(batch_signals, first_signals)
    _assert_opportunity_parity(
        batch_opps,
        list(_index(first_opps, "opportunity_id").values()),
    )
