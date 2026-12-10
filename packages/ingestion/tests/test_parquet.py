from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from market_intel_ingestion.batch.parquet import partition_path, write_records
from market_intel_ingestion.batch.records import build_bar_batch_record
from market_intel_ingestion.batch.sources import Bar
from market_intel_ingestion.common.config import BatchConfig


def make_record(
    symbol,
    day,
    close=100.0,
    ingest_ts_us=1_700_000_000_000_000,
    seq=0,
):
    bar = Bar(
        symbol=symbol,
        date=day,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=10,
    )
    return build_bar_batch_record(
        bar,
        run_id="run",
        batch_id="batch",
        ingest_ts_us=ingest_ts_us,
        seq=seq,
    )


def config(tmp_path):
    return BatchConfig(bronze_root=tmp_path, dataset="records")


def test_writes_partitioned_file(tmp_path):
    cfg = config(tmp_path)
    records = [make_record("AAPL", date(2026, 1, 5)), make_record("MSFT", date(2026, 1, 5))]
    paths = write_records(records, cfg)
    assert len(paths) == 2
    for path in paths:
        assert path.exists()
        assert path.name == "data.parquet"
        assert path.parent.parent.name == "event_date=2026-01-05"


def test_partition_path_is_hive_style(tmp_path):
    path = partition_path(tmp_path, "records", "2026-01-05", "XNAS:AAPL")
    expected = tmp_path / "records" / "event_date=2026-01-05" / "entity=XNAS:AAPL" / "data.parquet"
    assert path == expected


def test_rerun_dedups_on_event_id(tmp_path):
    cfg = config(tmp_path)
    day = date(2026, 1, 5)
    first = [make_record("AAPL", day, close=100.0, ingest_ts_us=1_700_000_000_000_000)]
    write_records(first, cfg)

    second = [make_record("AAPL", day, close=101.0, ingest_ts_us=1_700_000_000_000_100)]
    write_records(second, cfg)

    path = partition_path(cfg.bronze_root, cfg.dataset, "2026-01-05", "AAPL")
    rows = pq.read_table(path).to_pylist()
    assert len(rows) == 1
    assert rows[0]["close"] == 101.0
    assert rows[0]["ingest_ts_us"] == 1_700_000_000_000_100


def test_out_of_order_rows_are_sorted_within_partition(tmp_path):
    cfg = config(tmp_path)
    day = date(2026, 1, 5)
    # Same entity/day, delivered out of sequence order and interleaved.
    records = [
        make_record("AAPL", day, seq=2),
        make_record("MSFT", day, seq=1),
        make_record("AAPL", day, seq=0),
        make_record("AAPL", day, seq=1),
        make_record("MSFT", day, seq=0),
    ]
    write_records(records, cfg)

    aapl = pq.read_table(partition_path(tmp_path, "records", "2026-01-05", "AAPL")).to_pylist()
    msft = pq.read_table(partition_path(tmp_path, "records", "2026-01-05", "MSFT")).to_pylist()
    assert [row["seq"] for row in aapl] == [0, 1, 2]
    assert [row["seq"] for row in msft] == [0, 1]
    # Deterministic IDs remain unique per seq.
    assert len({row["event_id"] for row in aapl}) == 3


def test_out_of_order_days_stay_in_their_partitions(tmp_path):
    cfg = config(tmp_path)
    records = [
        make_record("AAPL", date(2026, 1, 7), close=107.0),
        make_record("AAPL", date(2026, 1, 5), close=105.0),
        make_record("AAPL", date(2026, 1, 6), close=106.0),
    ]
    paths = write_records(records, cfg)
    assert len(paths) == 3
    for day, close in (("2026-01-05", 105.0), ("2026-01-06", 106.0), ("2026-01-07", 107.0)):
        rows = pq.read_table(partition_path(tmp_path, "records", day, "AAPL")).to_pylist()
        assert len(rows) == 1
        assert rows[0]["close"] == close


def test_older_ingest_does_not_downgrade_duplicate(tmp_path):
    cfg = config(tmp_path)
    day = date(2026, 1, 5)
    write_records([make_record("AAPL", day, close=100.0, ingest_ts_us=2_000)], cfg)
    # A replay with an older ingest timestamp and different payload must not win.
    write_records([make_record("AAPL", day, close=999.0, ingest_ts_us=1_000)], cfg)
    rows = pq.read_table(partition_path(tmp_path, "records", "2026-01-05", "AAPL")).to_pylist()
    assert len(rows) == 1
    assert rows[0]["close"] == 100.0
    assert rows[0]["ingest_ts_us"] == 2_000


def test_multiple_days_stay_in_separate_partitions(tmp_path):
    cfg = config(tmp_path)
    records = [
        make_record("AAPL", date(2026, 1, 5)),
        make_record("AAPL", date(2026, 1, 6)),
    ]
    paths = write_records(records, cfg)
    assert len(paths) == 2
    assert {Path(p).parent.parent.name for p in paths} == {
        "event_date=2026-01-05",
        "event_date=2026-01-06",
    }


def test_duplicate_ids_within_one_batch_collapse(tmp_path):
    cfg = config(tmp_path)
    day = date(2026, 1, 5)
    records = [
        make_record("AAPL", day, close=100.0, ingest_ts_us=1),
        make_record("AAPL", day, close=200.0, ingest_ts_us=2),
    ]
    write_records(records, cfg)
    path = partition_path(cfg.bronze_root, cfg.dataset, "2026-01-05", "AAPL")
    rows = pq.read_table(path).to_pylist()
    assert len(rows) == 1
    assert rows[0]["close"] == 200.0
