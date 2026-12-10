"""Batch ingestion orchestration."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Protocol, cast

from market_intel_contracts.schema import validate_batch_record

from ..common.config import BatchConfig
from ..common.retry import retry_call
from .parquet import write_records
from .records import build_bar_batch_record
from .sources import Bar, SyntheticSource

__all__ = ["BarSource", "IngestionSummary", "run_batch_ingestion"]


class BarSource(Protocol):
    def fetch(self, symbol: str, start: date, end: date) -> list[Bar]: ...


@dataclass
class IngestionSummary:
    run_id: str
    batch_id: str
    symbols_requested: int
    records_written: int = 0
    partitions_written: int = 0
    files: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def run_batch_ingestion(
    symbols: Iterable[str],
    start: date,
    end: date,
    *,
    config: BatchConfig | None = None,
    source: BarSource | None = None,
    source_name: str | None = None,
    logger: logging.Logger | None = None,
    now_us: Callable[[], int] = lambda: time.time_ns() // 1000,
) -> IngestionSummary:
    """Ingest ``symbols`` in ``[start, end]`` into partitioned Parquet.

    Each row gets the same deterministic ``event_id`` a live event would derive,
    so reruns and backfills deduplicate against themselves and the streaming path.
    """
    if start > end:
        raise ValueError(f"start {start} is after end {end}")

    config = config or BatchConfig.from_env()
    source = source or SyntheticSource()
    source_name = source_name or ("synthetic" if isinstance(source, SyntheticSource) else "vendor")
    logger = logger or logging.getLogger("market_intel_ingestion.batch")

    symbol_list = [s.strip().upper() for s in symbols if s.strip()]
    run_id = uuid.uuid4().hex
    batch_id = f"batch-{run_id}"
    ingest_ts_us = now_us()

    summary = IngestionSummary(
        run_id=run_id,
        batch_id=batch_id,
        symbols_requested=len(symbol_list),
    )

    for symbol in symbol_list:

        def _on_retry(
            attempt: int, exc: BaseException, delay: float, _symbol: str = symbol
        ) -> None:
            logger.warning(
                "retrying %s after attempt %d: %s (sleep %.2fs)",
                _symbol,
                attempt,
                exc,
                delay,
            )

        try:
            bars = retry_call(
                source.fetch,
                symbol,
                start,
                end,
                attempts=config.max_retries,
                base_delay=config.retry_base_seconds,
                max_delay=config.retry_max_seconds,
                on_retry=_on_retry,
            )
            bar_list = _as_bar_slice(bars)
            records = [
                build_bar_batch_record(
                    bar,
                    run_id=run_id,
                    batch_id=batch_id,
                    ingest_ts_us=ingest_ts_us,
                    source=source_name,
                )
                for bar in bar_list
            ]
            for record in records:
                errors = validate_batch_record(record)
                if errors:
                    raise ValueError("; ".join(errors))

            # Build + validate every record before writing so a malformed slice
            # never produces a partial symbol ingest.
            paths = write_records(records, config)
            summary.records_written += len(records)
            summary.partitions_written += len(paths)
            summary.files.extend(str(p) for p in paths)
            logger.info(
                "ingested %s: %d bars across %d partitions [run_id=%s]",
                symbol,
                len(bar_list),
                len(paths),
                run_id,
            )
        except Exception as exc:  # noqa: BLE001 - per-symbol failures are isolated
            logger.error("failed to ingest %s: %s [run_id=%s]", symbol, exc, run_id)
            summary.errors.append(f"{symbol}: {exc}")

    logger.info(
        "batch ingestion complete: %d/%d symbols, %d records, run_id=%s",
        summary.symbols_requested - len(summary.errors),
        summary.symbols_requested,
        summary.records_written,
        run_id,
    )
    return summary


def _as_bar_slice(value: object) -> list[Any]:
    """Validate that a source returned an iterable slice, not None/scalar."""
    if value is None:
        raise ValueError("source returned None instead of a slice of bars")
    if isinstance(value, (str, bytes, dict)):
        raise ValueError(f"source returned {type(value).__name__} instead of a slice of bars")
    try:
        return list(cast(Iterable[Any], value))
    except TypeError as exc:
        raise ValueError(
            f"source returned non-iterable {type(value).__name__} instead of a slice of bars"
        ) from exc
