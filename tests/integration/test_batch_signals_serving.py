"""Batch Parquet -> shared operators -> partitioned signals/opportunities -> serving."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from market_intel_compute.quant import QuantSpec
from market_intel_compute.signals import OpportunitySpec, SignalSpec
from market_intel_contracts import schema
from market_intel_ingestion.batch.analytics import read_bronze_records, run_batch_analytics
from market_intel_ingestion.batch.job import run_batch_ingestion
from market_intel_ingestion.batch.sources import SyntheticSource
from market_intel_ingestion.common.config import BatchConfig
from market_intel_serving import load_store, read_opportunities, read_signals

pytestmark = pytest.mark.integration

START = date(2026, 1, 5)
END = date(2026, 1, 30)


def _config(tmp_path: Path) -> BatchConfig:
    return BatchConfig(
        bronze_root=tmp_path,
        dataset="records",
        max_retries=2,
        retry_base_seconds=0.0,
        allowed_lateness_us=0,
    )


def _specs() -> list[SignalSpec]:
    return [
        SignalSpec("momentum", QuantSpec("momentum", 3), model_version="momentum-v1"),
        SignalSpec("zscore", QuantSpec("zscore", 3), model_version="zscore-v1"),
        SignalSpec("average", QuantSpec("aggregate", 3, aggregate="mean"), model_version="avg-v1"),
    ]


def _opportunities() -> list[OpportunitySpec]:
    return [
        OpportunitySpec("xsec-momentum", ("momentum",), model_version="rank-v1"),
        OpportunitySpec(
            "xsec-blend", ("momentum", "zscore"), model_version="rank-v1", horizon="5d"
        ),
    ]


def test_batch_analytics_writes_servable_signals_and_is_idempotent(tmp_path: Path) -> None:
    config = _config(tmp_path)
    ingestion = run_batch_ingestion(
        ["AAPL", "MSFT", "NVDA"], START, END, config=config, source=SyntheticSource()
    )
    assert ingestion.errors == []
    assert ingestion.records_written > 0

    records = read_bronze_records(config)
    first = run_batch_analytics(
        records,
        config=config,
        signal_specs=_specs(),
        opportunity_specs=_opportunities(),
    )
    assert first.signals_written > 0
    assert first.opportunities_written > 0

    signals = read_signals(tmp_path / "signals")
    opportunities = read_opportunities(tmp_path / "opportunities")
    assert len(signals) == first.signals_written
    assert len(opportunities) == first.opportunities_written
    for signal in signals:
        assert schema.validate_signal_event(signal) == []
    for opportunity in opportunities:
        assert schema.validate_opportunity_event(opportunity) == []

    store = load_store(tmp_path)
    assert store.signals(entity_id="AAPL")
    assert store.top_opportunities(limit=3)

    # Re-running the same deterministic backfill must not duplicate rows.
    second = run_batch_analytics(
        records,
        config=config,
        signal_specs=_specs(),
        opportunity_specs=_opportunities(),
    )
    assert second.watermark_us == first.watermark_us
    assert len(read_signals(tmp_path / "signals")) == first.signals_written
    assert len(read_opportunities(tmp_path / "opportunities")) == first.opportunities_written
