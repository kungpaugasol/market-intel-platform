"""End-to-end: batch Parquet -> contract IDs -> RecordStream compute -> codec."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from market_intel_codec import decode_ohlcv, encode_ohlcv
from market_intel_compute.runners import RecordStream
from market_intel_contracts import ids
from market_intel_ingestion.batch.job import run_batch_ingestion
from market_intel_ingestion.batch.sources import SyntheticSource
from market_intel_ingestion.common.config import BatchConfig

pytestmark = pytest.mark.integration

START = date(2026, 1, 5)  # Monday
END = date(2026, 1, 9)  # Friday


def _config(tmp_path: Path) -> BatchConfig:
    return BatchConfig(
        bronze_root=tmp_path,
        dataset="records",
        max_retries=2,
        retry_base_seconds=0.0,
    )


def _read_rows(tmp_path: Path) -> list[dict]:
    rows: list[dict] = []
    for path in sorted(tmp_path.rglob("*.parquet")):
        rows.extend(pq.read_table(path).to_pylist())
    return rows


def test_batch_to_compute_to_codec(tmp_path: Path) -> None:
    cfg = _config(tmp_path)
    summary = run_batch_ingestion(
        ["AAPL", "MSFT"], START, END, config=cfg, source=SyntheticSource()
    )
    assert summary.errors == []
    assert summary.records_written == 10  # 2 symbols x 5 weekdays

    rows = _read_rows(tmp_path)
    assert len(rows) == 10

    # Every batch row carries the deterministic contract ID a live event would.
    for row in rows:
        expected = ids.event_id(
            source=row["source"],
            entity_id=row["entity_id"],
            event_type=row["event_type"],
            event_ts_us=row["event_ts_us"],
            seq=row["seq"],
        )
        assert row["event_id"] == expected

    # Rerunning the backfill deduplicates on the deterministic IDs.
    run_batch_ingestion(["AAPL", "MSFT"], START, END, config=cfg, source=SyntheticSource())
    assert len(_read_rows(tmp_path)) == 10

    # The same operator code runs identically over records via both backends.
    stream = RecordStream.from_records(rows).filter(lambda r: r["close"] > 0)
    walk = stream.reduce("close", init=0.0, strategy="walk")
    codegen = stream.reduce("close", init=0.0, strategy="codegen")
    assert walk == pytest.approx(codegen, rel=1e-12)

    # Codec round-trips the numeric columns losslessly.
    ordered = sorted(rows, key=lambda r: (r["entity_id"], r["event_ts_us"]))
    ohlcv = [
        {
            "timestamp": r["event_ts_us"],
            "open": r["open"],
            "high": r["high"],
            "low": r["low"],
            "close": r["close"],
            "volume": r["volume"],
        }
        for r in ordered
    ]
    data = encode_ohlcv(ohlcv, symbols=[r["entity_id"] for r in ordered])
    count, decoded = decode_ohlcv(data)
    assert count == len(ordered)
    assert decoded["close"] == [r["close"] for r in ordered]
    assert decoded["symbol"] == [r["entity_id"] for r in ordered]
