from __future__ import annotations

from pathlib import Path

from market_intel_contracts.models import make_opportunity_event, make_signal_event
from market_intel_serving import (
    EventStore,
    JsonlSink,
    read_opportunities,
    read_signals,
    write_opportunity_records,
    write_signal_records,
)

US = 1_700_000_000_000_000


def signal(computed_ts_us: int = US, value: float = 0.1, window_end_ts_us: int = US) -> dict:
    return make_signal_event(
        entity_id="AAPL",
        signal_type="momentum",
        value=value,
        confidence=1.0,
        window_start_ts_us=window_end_ts_us - 10,
        window_end_ts_us=window_end_ts_us,
        computed_ts_us=computed_ts_us,
    )


def opportunity(computed_ts_us: int = US, score: float = 0.5) -> dict:
    return make_opportunity_event(
        strategy="xsec",
        subject="AAPL",
        ranking_score=score,
        horizon="1d",
        signal_ids=[signal()["signal_id"]],
        computed_ts_us=computed_ts_us,
        window_end_ts_us=computed_ts_us,
    )


def test_store_upserts_are_idempotent_and_keep_newest() -> None:
    store = EventStore()
    first = signal(computed_ts_us=US, value=0.1)
    assert store.upsert_signal(first) is True
    assert store.upsert_signal(first) is False
    newer = signal(computed_ts_us=US + 1, value=0.2)
    newer["signal_id"] = first["signal_id"]
    assert store.upsert_signal(newer) is True
    stale = signal(computed_ts_us=US - 1, value=-1.0)
    stale["signal_id"] = first["signal_id"]
    assert store.upsert_signal(stale) is False
    assert store.latest_signal("AAPL", "momentum")["value"] == 0.2


def test_opportunity_latest_window_wins_across_different_ids() -> None:
    store = EventStore()
    old = opportunity(computed_ts_us=US, score=0.2)
    new = opportunity(computed_ts_us=US + 100, score=0.9)
    assert old["opportunity_id"] == new["opportunity_id"]
    store.upsert_opportunity(old)
    store.upsert_opportunity(new)
    assert store.top_opportunities(1)[0]["ranking_score"] == 0.9


def test_jsonl_sink_replay_is_idempotent(tmp_path: Path) -> None:
    path = tmp_path / "signals.jsonl"
    sink = JsonlSink(path, "signals")
    assert sink.write_signals([signal()]) == 1
    assert sink.write_signals([signal()]) == 0
    reloaded = JsonlSink(path, "signals")
    assert reloaded.write_signals([signal()]) == 0
    assert len(reloaded.store.signals()) == 1


def test_parquet_round_trip_preserves_contract_fields(tmp_path: Path) -> None:
    signals = [
        signal(computed_ts_us=US + i, value=0.1 * i, window_end_ts_us=US + i) for i in range(3)
    ]
    write_signal_records(signals, tmp_path)
    loaded = read_signals(tmp_path / "signals")
    assert len(loaded) == 3
    assert loaded[0]["metadata"] == {}
    assert loaded[0]["computed_ts_us"] == US

    opps = [opportunity(computed_ts_us=US)]
    write_opportunity_records(opps, tmp_path)
    loaded_opps = read_opportunities(tmp_path / "opportunities")
    assert len(loaded_opps) == 1
    assert loaded_opps[0]["opportunity_id"] == opps[0]["opportunity_id"]
    assert loaded_opps[0]["signal_ids"] == opps[0]["signal_ids"]
