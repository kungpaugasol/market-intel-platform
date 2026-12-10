from __future__ import annotations

import json
import random
from collections.abc import Sequence

import pytest

from market_intel_compute.quant import QuantSpec
from market_intel_compute.signals import OpportunitySpec, SignalSpec
from market_intel_compute.streaming import StreamProcessor


def make_records(entity: str = "AAPL", count: int = 8) -> list[dict]:
    return [
        {
            "event_id": f"{entity}-{i}",
            "entity_id": entity,
            "event_ts_us": 1_000 + i * 10,
            "seq": i,
            "ingest_ts_us": 2_000 + i,
            "close": 100.0 + i,
        }
        for i in range(count)
    ]


def processor(
    allowed_lateness_us: int = 10,
    opportunity_specs: Sequence[OpportunitySpec] = (),
) -> StreamProcessor:
    return StreamProcessor(
        [SignalSpec("momentum", QuantSpec("momentum", 2))],
        opportunity_specs,
        allowed_lateness_us=allowed_lateness_us,
    )


def signal_values(result) -> dict[str, float]:
    return {signal["signal_id"]: signal["value"] for signal in result.signals}


def test_watermark_advances_monotonically() -> None:
    stream = processor()
    stream.observe(make_records(count=3))
    assert stream.watermark_us == 1_020 - 10
    stream.observe([{"event_ts_us": 1_500, "entity_id": "MSFT", "seq": 0, "close": 10.0}])
    assert stream.watermark_us == 1_500 - 10


def test_late_records_are_dead_lettered_not_emitted() -> None:
    stream = processor(allowed_lateness_us=900)
    first = stream.observe(make_records(count=8))
    assert first.signals, "full history should emit signals before the late arrival"
    assert stream.watermark_us == 1_070 - 900

    result = stream.observe(
        [
            {
                "event_id": "late",
                "entity_id": "AAPL",
                "event_ts_us": 100,
                "seq": 99,
                "close": 1.0,
            }
        ]
    )
    assert [record["event_id"] for record in result.late] == ["late"]
    # The late event is below the watermark and must not create or change output.
    assert result.signals == []
    assert result.opportunities == []


def test_out_of_order_arrivals_match_time_ordered_arrivals() -> None:
    records = make_records(count=8)
    shuffled = list(records)
    random.Random(7).shuffle(shuffled)

    ordered_stream = processor(allowed_lateness_us=1_000_000)
    shuffled_stream = processor(allowed_lateness_us=1_000_000)
    ordered = ordered_stream.observe(records)
    out_of_order = shuffled_stream.observe(shuffled)

    ordered_values = signal_values(ordered)
    shuffled_values = signal_values(out_of_order)
    assert set(ordered_values) == set(shuffled_values)
    for signal_id, value in ordered_values.items():
        assert shuffled_values[signal_id] == pytest.approx(value, rel=1e-12, abs=1e-12)


def test_replaying_the_same_records_is_idempotent() -> None:
    records = make_records()
    stream = processor(allowed_lateness_us=1_000_000)
    first = stream.observe(records)
    assert first.signals
    second = stream.observe(records)
    assert second.signals == []
    assert second.opportunities == []


def test_duplicate_replays_are_idempotent_for_signals_and_opportunities() -> None:
    records = [
        *make_records("AAPL", count=8),
        *make_records("MSFT", count=8),
    ]
    opportunity = OpportunitySpec("xsec-momentum", ("momentum",), model_version="rank-v1")
    stream = processor(
        allowed_lateness_us=1_000_000,
        opportunity_specs=[opportunity],
    )

    first = stream.observe(records)
    assert first.signals
    assert first.opportunities
    replay = stream.observe(records)
    assert replay.signals == []
    assert replay.opportunities == []
    assert stream.flush().signals == []
    assert stream.flush().opportunities == []


def test_multi_entity_cross_sectional_ranking() -> None:
    records: list[dict] = []
    for entity, step, offset in (
        ("AAPL", 1.0, 0.0),
        ("MSFT", 0.1, 5.0),
        ("NVDA", -1.0, 10.0),
    ):
        for i in range(8):
            records.append(
                {
                    "event_id": f"{entity}-{i}",
                    "entity_id": entity,
                    "event_ts_us": 1_000 + i * 10,
                    "seq": i,
                    "ingest_ts_us": 2_000 + i,
                    "close": 100.0 + offset + step * i,
                }
            )
    random.Random(11).shuffle(records)

    opportunity = OpportunitySpec("xsec-momentum", ("momentum",), model_version="rank-v1")
    stream = processor(
        allowed_lateness_us=1_000_000,
        opportunity_specs=[opportunity],
    )
    result = stream.observe(records)
    ranked = {item["subject"]: item for item in result.opportunities}
    assert set(ranked) == {"AAPL", "MSFT", "NVDA"}
    assert ranked["AAPL"]["ranking_score"] == pytest.approx(1.0)
    assert ranked["MSFT"]["ranking_score"] == pytest.approx(0.5)
    assert ranked["NVDA"]["ranking_score"] == pytest.approx(0.0)

    for item in ranked.values():
        assert len(item["signal_ids"]) == 1
        rationale = json.loads(item["rationale"])
        assert set(rationale) == {"raw_score", "rank", "signals"}
        assert "momentum" in rationale["signals"]
