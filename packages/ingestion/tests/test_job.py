import math
from datetime import date

import pyarrow.parquet as pq
import pytest

from market_intel_ingestion.batch.job import run_batch_ingestion
from market_intel_ingestion.batch.parquet import partition_path
from market_intel_ingestion.batch.sources import Bar, SyntheticSource
from market_intel_ingestion.common.config import BatchConfig


def cfg(tmp_path):
    return BatchConfig(bronze_root=tmp_path, dataset="records", max_retries=2, retry_base_seconds=0)


def bar(symbol, day, close=100.0):
    return Bar(
        symbol=symbol,
        date=day,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=10,
    )


class SliceSource:
    def __init__(self, slices):
        self.slices = slices

    def fetch(self, symbol, start, end):
        return self.slices.get(symbol, [])


def read_rows(root, day, symbol):
    return pq.read_table(partition_path(root, "records", day, symbol)).to_pylist()


def test_run_ingests_all_weekdays(tmp_path):
    summary = run_batch_ingestion(
        ["AAPL", "MSFT"],
        date(2026, 1, 5),
        date(2026, 1, 7),
        config=cfg(tmp_path),
        source=SyntheticSource(),
        logger=None,
    )
    assert summary.errors == []
    assert summary.records_written == 6
    assert summary.partitions_written == 6


def test_rerun_is_idempotent(tmp_path):
    kwargs = dict(
        symbols=["AAPL"],
        start=date(2026, 1, 5),
        end=date(2026, 1, 6),
        config=cfg(tmp_path),
        source=SyntheticSource(),
    )
    first = run_batch_ingestion(**kwargs)
    second = run_batch_ingestion(**kwargs)
    assert first.run_id != second.run_id
    assert second.records_written == 2
    for day in ("2026-01-05", "2026-01-06"):
        assert len(read_rows(tmp_path, day, "AAPL")) == 1


def test_out_of_order_backfill_and_cross_run_duplicates(tmp_path):
    # Run 1 sees a later day before an earlier one.
    run1_source = SliceSource(
        {
            "AAPL": [
                bar("AAPL", date(2026, 1, 7), close=107.0),
                bar("AAPL", date(2026, 1, 5), close=105.0),
            ]
        }
    )
    first = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 7),
        config=cfg(tmp_path),
        source=run1_source,
        now_us=lambda: 2_000,
    )
    assert first.errors == []
    assert first.records_written == 2

    # Run 2 backfills the middle day and replays day 5 with an OLDER ingest time.
    # The deterministic event_id must collapse the replay without downgrading it.
    run2_source = SliceSource(
        {
            "AAPL": [
                bar("AAPL", date(2026, 1, 6), close=106.0),
                bar("AAPL", date(2026, 1, 5), close=999.0),
            ]
        }
    )
    second = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 7),
        config=cfg(tmp_path),
        source=run2_source,
        now_us=lambda: 1_000,
    )
    assert second.errors == []

    assert read_rows(tmp_path, "2026-01-05", "AAPL")[0]["close"] == 105.0
    assert read_rows(tmp_path, "2026-01-06", "AAPL")[0]["close"] == 106.0
    assert read_rows(tmp_path, "2026-01-07", "AAPL")[0]["close"] == 107.0


def test_duplicate_replay_with_newer_ingest_updates(tmp_path):
    source = SliceSource({"AAPL": [bar("AAPL", date(2026, 1, 5), close=100.0)]})
    run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=source,
        now_us=lambda: 1_000,
    )
    source = SliceSource({"AAPL": [bar("AAPL", date(2026, 1, 5), close=111.0)]})
    run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=source,
        now_us=lambda: 2_000,
    )
    rows = read_rows(tmp_path, "2026-01-05", "AAPL")
    assert len(rows) == 1
    assert rows[0]["close"] == 111.0


def test_empty_symbol_list(tmp_path):
    summary = run_batch_ingestion(
        [], date(2026, 1, 5), date(2026, 1, 5), config=cfg(tmp_path), source=SyntheticSource()
    )
    assert summary.records_written == 0
    assert summary.partitions_written == 0
    assert summary.errors == []
    assert list(tmp_path.rglob("*.parquet")) == []


def test_empty_source_slice_writes_nothing(tmp_path):
    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=SliceSource({}),
    )
    assert summary.errors == []
    assert summary.records_written == 0
    assert list(tmp_path.rglob("*.parquet")) == []


def test_source_returning_none_is_reported(tmp_path):
    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=SliceSource({"AAPL": None}),
    )
    assert summary.records_written == 0
    assert len(summary.errors) == 1
    assert "None" in summary.errors[0]
    assert list(tmp_path.rglob("*.parquet")) == []


def test_source_returning_non_iterable_is_reported(tmp_path):
    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=SliceSource({"AAPL": bar("AAPL", date(2026, 1, 5))}),
    )
    assert summary.records_written == 0
    assert len(summary.errors) == 1
    assert "non-iterable" in summary.errors[0]


def test_source_returning_mapping_slice_is_reported(tmp_path):
    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=SliceSource({"AAPL": {"symbol": "AAPL"}}),
    )
    assert summary.records_written == 0
    assert len(summary.errors) == 1
    assert "dict" in summary.errors[0]


def test_malformed_bar_is_isolated_and_no_partial_write(tmp_path):
    class MixedSource:
        def fetch(self, symbol, start, end):
            if symbol == "GOOD":
                return [bar("GOOD", date(2026, 1, 5))]
            return [
                bar("BAD", date(2026, 1, 5)),
                bar("BAD", date(2026, 1, 6), close=math.nan),
            ]

    summary = run_batch_ingestion(
        ["GOOD", "BAD"],
        date(2026, 1, 5),
        date(2026, 1, 6),
        config=cfg(tmp_path),
        source=MixedSource(),
    )
    assert summary.records_written == 1
    assert len(summary.errors) == 1
    assert summary.errors[0].startswith("BAD:")
    paths = list(tmp_path.rglob("*.parquet"))
    assert len(paths) == 1
    assert "GOOD" in str(paths[0])
    assert not (tmp_path / "records" / "event_date=2026-01-06" / "entity=BAD").exists()


def test_generator_slice_failure_writes_nothing(tmp_path):
    class ExplodingGeneratorSource:
        def fetch(self, symbol, start, end):
            def gen():
                yield bar("AAPL", date(2026, 1, 5))
                raise RuntimeError("vendor slice corrupted")

            return gen()

    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=ExplodingGeneratorSource(),
    )
    assert summary.records_written == 0
    assert len(summary.errors) == 1
    assert "vendor slice corrupted" in summary.errors[0]
    assert list(tmp_path.rglob("*.parquet")) == []


def test_empty_generator_slice_is_noop(tmp_path):
    class EmptyGeneratorSource:
        def fetch(self, symbol, start, end):
            return iter(())

    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=EmptyGeneratorSource(),
    )
    assert summary.errors == []
    assert summary.records_written == 0


@pytest.mark.parametrize("bad_value", [math.nan, math.inf, -math.inf])
def test_non_finite_prices_rejected_at_job_level(tmp_path, bad_value):
    source = SliceSource({"AAPL": [bar("AAPL", date(2026, 1, 5), close=bad_value)]})
    summary = run_batch_ingestion(
        ["AAPL"],
        date(2026, 1, 5),
        date(2026, 1, 5),
        config=cfg(tmp_path),
        source=source,
    )
    assert summary.records_written == 0
    assert len(summary.errors) == 1
    assert list(tmp_path.rglob("*.parquet")) == []
