"""Batch execution of the shared quant pipeline over partitioned Parquet."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from market_intel_compute.presets import default_opportunity_specs, default_signal_specs
from market_intel_compute.signals import (
    OpportunitySpec,
    SignalSpec,
    compute_pipeline,
    prepare_records,
)
from market_intel_serving import write_opportunity_records, write_signal_records

from ..common.config import BatchConfig

__all__ = [
    "AnalyticsSummary",
    "read_bronze_records",
    "run_batch_analytics",
    "run_batch_compute",
]


@dataclass
class AnalyticsSummary:
    watermark_us: int
    records_read: int
    signals_written: int = 0
    opportunities_written: int = 0
    files: list[str] = field(default_factory=list)


def read_bronze_records(config: BatchConfig) -> list[dict[str, Any]]:
    """Read every row from the configured partitioned bronze dataset."""
    root = Path(config.bronze_root) / config.dataset
    if not root.exists():
        return []
    rows: list[dict[str, Any]] = []
    for path in sorted(root.rglob("*.parquet")):
        rows.extend(pq.read_table(path).to_pylist())
    return rows


def _default_watermark(records: Sequence[Any], allowed_lateness_us: int) -> int:
    """Batch treats the earliest event (minus lateness) as the watermark.

    Unlike a live stream there is no arrival order to bound, so a historical
    backfill should evaluate the full window rather than declaring old bars late.
    """
    if not records:
        return 0
    earliest = min(int(record.get("event_ts_us", 0)) for record in records)
    return max(0, earliest - allowed_lateness_us)


def run_batch_analytics(
    records: Iterable[dict[str, Any]],
    *,
    config: BatchConfig,
    signal_specs: Sequence[SignalSpec] | None = None,
    opportunity_specs: Sequence[OpportunitySpec] | None = None,
    watermark_us: int | None = None,
    logger: logging.Logger | None = None,
) -> AnalyticsSummary:
    """Compute signals/opportunities and write them to partitioned Parquet."""
    logger = logger or logging.getLogger("market_intel_ingestion.batch")
    prepared = prepare_records(records)
    specs = tuple(signal_specs) if signal_specs is not None else default_signal_specs()
    opp_specs = (
        tuple(opportunity_specs) if opportunity_specs is not None else default_opportunity_specs()
    )
    if watermark_us is None:
        watermark_us = _default_watermark(prepared, config.allowed_lateness_us)

    signals, opportunities = compute_pipeline(
        prepared,
        specs,
        opp_specs,
        watermark_us=watermark_us,
    )
    signal_paths = write_signal_records(signals, config.bronze_root)
    opportunity_paths = write_opportunity_records(opportunities, config.bronze_root)
    logger.info(
        "batch analytics complete: records=%d signals=%d opportunities=%d watermark=%d",
        len(prepared),
        len(signals),
        len(opportunities),
        watermark_us,
    )
    return AnalyticsSummary(
        watermark_us=watermark_us,
        records_read=len(prepared),
        signals_written=len(signals),
        opportunities_written=len(opportunities),
        files=[str(path) for path in [*signal_paths, *opportunity_paths]],
    )


def run_batch_compute(
    *,
    config: BatchConfig,
    signal_specs: Sequence[SignalSpec] | None = None,
    opportunity_specs: Sequence[OpportunitySpec] | None = None,
    watermark_us: int | None = None,
    logger: logging.Logger | None = None,
) -> AnalyticsSummary:
    """Read bronze Parquet and run :func:`run_batch_analytics` over it."""
    return run_batch_analytics(
        read_bronze_records(config),
        config=config,
        signal_specs=signal_specs,
        opportunity_specs=opportunity_specs,
        watermark_us=watermark_us,
        logger=logger,
    )
