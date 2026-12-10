"""Batch vendor ingestion -> partitioned Parquet bronze and derived events."""

from .analytics import (
    AnalyticsSummary,
    read_bronze_records,
    run_batch_analytics,
    run_batch_compute,
)
from .job import IngestionSummary, run_batch_ingestion
from .parquet import flatten_record, partition_path, write_records
from .records import build_bar_batch_record
from .sources import Bar, SyntheticSource, YFinanceSource

__all__ = [
    "AnalyticsSummary",
    "Bar",
    "IngestionSummary",
    "SyntheticSource",
    "YFinanceSource",
    "build_bar_batch_record",
    "flatten_record",
    "partition_path",
    "read_bronze_records",
    "run_batch_analytics",
    "run_batch_compute",
    "run_batch_ingestion",
    "write_records",
]
