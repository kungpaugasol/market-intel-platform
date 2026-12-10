"""Partitioned Parquet bronze writer with deterministic-ID deduplication."""

from __future__ import annotations

import os
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ..common.config import BatchConfig

__all__ = [
    "BATCH_PARQUET_SCHEMA",
    "event_date",
    "flatten_record",
    "partition_path",
    "write_records",
]

_UTC = UTC

BATCH_PARQUET_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("entity_id", pa.string()),
        ("entity_type", pa.string()),
        ("event_type", pa.string()),
        ("event_ts_us", pa.int64()),
        ("ingest_ts_us", pa.int64()),
        ("seq", pa.int64()),
        ("source", pa.string()),
        ("schema_version", pa.string()),
        ("batch_id", pa.string()),
        ("run_id", pa.string()),
        ("interval", pa.string()),
        ("bar_start_ts_us", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("event_date", pa.string()),
    ]
)

_COLUMNS = [field.name for field in BATCH_PARQUET_SCHEMA]


def event_date(event_ts_us: int) -> str:
    return datetime.fromtimestamp(event_ts_us / 1_000_000, tz=_UTC).date().isoformat()


def flatten_record(record: dict[str, Any]) -> dict[str, Any]:
    payload = record.get("payload") or {}
    return {
        "event_id": record["event_id"],
        "entity_id": record["entity_id"],
        "entity_type": record["entity_type"],
        "event_type": record["event_type"],
        "event_ts_us": int(record["event_ts_us"]),
        "ingest_ts_us": int(record["ingest_ts_us"]),
        "seq": int(record["seq"]),
        "source": record["source"],
        "schema_version": record["schema_version"],
        "batch_id": record["batch_id"],
        "run_id": record["run_id"],
        "interval": payload.get("interval"),
        "bar_start_ts_us": payload.get("bar_start_ts_us"),
        "open": payload.get("open"),
        "high": payload.get("high"),
        "low": payload.get("low"),
        "close": payload.get("close"),
        "volume": payload.get("volume"),
        "event_date": event_date(int(record["event_ts_us"])),
    }


def _safe_partition_value(value: str) -> str:
    return value.replace("/", "_").replace("\\", "_")


def partition_path(root: Path, dataset: str, event_date_str: str, entity_id: str) -> Path:
    return (
        Path(root)
        / dataset
        / f"event_date={event_date_str}"
        / f"entity={_safe_partition_value(entity_id)}"
        / "data.parquet"
    )


def _dedup(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the latest row per deterministic ``event_id``.

    ``event_id`` is the dedup key, so live/batch overlap collapses. Sorting by
    ``(ingest_ts_us, event_id)`` before insertion means the newest ingest wins.
    """
    ordered = sorted(rows, key=lambda r: (r["ingest_ts_us"], r["event_id"]))
    by_id: dict[str, dict[str, Any]] = {}
    for row in ordered:
        by_id[row["event_id"]] = row
    return sorted(
        by_id.values(),
        key=lambda r: (r["entity_id"], r["event_ts_us"], r["seq"], r["event_id"]),
    )


def _read_existing(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return pq.read_table(path).to_pylist()


def _atomic_write(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=BATCH_PARQUET_SCHEMA)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, path)


def write_records(records: Iterable[dict[str, Any]], config: BatchConfig) -> list[Path]:
    """Write batch records, merging and deduplicating within each partition."""
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for record in records:
        flat = flatten_record(record)
        grouped.setdefault((flat["event_date"], flat["entity_id"]), []).append(flat)

    written: list[Path] = []
    for (day, entity), rows in grouped.items():
        path = partition_path(config.bronze_root, config.dataset, day, entity)
        merged = _dedup([*_read_existing(path), *rows])
        _atomic_write(path, merged)
        written.append(path)
    return written
