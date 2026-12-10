"""Partitioned Parquet persistence and read support for derived events."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .store import EventStore

__all__ = [
    "OPPORTUNITY_PARQUET_SCHEMA",
    "SIGNAL_PARQUET_SCHEMA",
    "load_store",
    "read_opportunities",
    "read_records",
    "read_signals",
    "write_opportunity_records",
    "write_signal_records",
]

Record = dict[str, Any]

SIGNAL_PARQUET_SCHEMA = pa.schema(
    [
        ("signal_id", pa.string()),
        ("entity_id", pa.string()),
        ("signal_type", pa.string()),
        ("value", pa.float64()),
        ("confidence", pa.float64()),
        ("window_start_ts_us", pa.int64()),
        ("window_end_ts_us", pa.int64()),
        ("computed_ts_us", pa.int64()),
        ("watermark_us", pa.int64()),
        ("model_version", pa.string()),
        ("schema_version", pa.string()),
        ("upstream_event_ids_json", pa.string()),
        ("metadata_json", pa.string()),
        ("event_date", pa.string()),
    ]
)

OPPORTUNITY_PARQUET_SCHEMA = pa.schema(
    [
        ("opportunity_id", pa.string()),
        ("strategy", pa.string()),
        ("subject", pa.string()),
        ("ranking_score", pa.float64()),
        ("horizon", pa.string()),
        ("signal_ids_json", pa.string()),
        ("rationale", pa.string()),
        ("computed_ts_us", pa.int64()),
        ("window_start_ts_us", pa.int64()),
        ("window_end_ts_us", pa.int64()),
        ("watermark_us", pa.int64()),
        ("model_version", pa.string()),
        ("schema_version", pa.string()),
        ("metadata_json", pa.string()),
        ("event_date", pa.string()),
    ]
)


def _event_date(ts_us: int) -> str:
    return datetime.fromtimestamp(ts_us / 1_000_000, tz=UTC).date().isoformat()


def _safe(value: str) -> str:
    return value.replace("/", "_").replace("\\", "_")


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _as_int(value: Any) -> int:
    if value is None:
        return 0
    return int(value)


def _signal_row(record: Record) -> Record:
    return {
        "signal_id": record["signal_id"],
        "entity_id": record["entity_id"],
        "signal_type": record["signal_type"],
        "value": float(record["value"]),
        "confidence": float(record["confidence"]),
        "window_start_ts_us": int(record["window_start_ts_us"]),
        "window_end_ts_us": int(record["window_end_ts_us"]),
        "computed_ts_us": int(record["computed_ts_us"]),
        "watermark_us": _as_int(record.get("watermark_us", record["window_end_ts_us"])),
        "model_version": record["model_version"],
        "schema_version": record["schema_version"],
        "upstream_event_ids_json": _json(list(record.get("upstream_event_ids", ()))),
        "metadata_json": _json(dict(record.get("metadata", {}))),
        "event_date": _event_date(int(record["window_end_ts_us"])),
    }


def _opportunity_row(record: Record) -> Record:
    return {
        "opportunity_id": record["opportunity_id"],
        "strategy": record["strategy"],
        "subject": record["subject"],
        "ranking_score": float(record["ranking_score"]),
        "horizon": record["horizon"],
        "signal_ids_json": _json(list(record.get("signal_ids", ()))),
        "rationale": record.get("rationale", ""),
        "computed_ts_us": int(record["computed_ts_us"]),
        "window_start_ts_us": _as_int(record.get("window_start_ts_us", record["computed_ts_us"])),
        "window_end_ts_us": _as_int(record.get("window_end_ts_us", record["computed_ts_us"])),
        "watermark_us": _as_int(record.get("watermark_us", record["computed_ts_us"])),
        "model_version": record["model_version"],
        "schema_version": record["schema_version"],
        "metadata_json": _json(dict(record.get("metadata", {}))),
        "event_date": _event_date(int(record["computed_ts_us"])),
    }


def _signal_record(row: Record) -> Record:
    record = dict(row)
    record["upstream_event_ids"] = json.loads(record.pop("upstream_event_ids_json"))
    record["metadata"] = json.loads(record.pop("metadata_json"))
    record.pop("event_date", None)
    return record


def _opportunity_record(row: Record) -> Record:
    record = dict(row)
    record["signal_ids"] = json.loads(record.pop("signal_ids_json"))
    record["metadata"] = json.loads(record.pop("metadata_json"))
    record.pop("event_date", None)
    return record


def _write_partitioned(
    rows: list[Record],
    root: str | Path,
    *,
    dataset: str,
    schema: pa.Schema,
    id_field: str,
    partition: Callable[[Record], tuple[str, ...]],
    sort_key: Callable[[Record], tuple[Any, ...]],
) -> list[Path]:
    grouped: dict[tuple[str, ...], list[Record]] = {}
    for row in rows:
        grouped.setdefault(partition(row), []).append(row)

    written: list[Path] = []
    for parts, incoming in grouped.items():
        path = Path(root).joinpath(dataset, *parts, "data.parquet")
        existing: list[Record] = []
        if path.exists():
            existing = pq.read_table(path).to_pylist()
        by_id: dict[str, Record] = {}
        for row in [*existing, *incoming]:
            current = by_id.get(row[id_field])
            if current is None or int(row["computed_ts_us"]) >= int(current["computed_ts_us"]):
                by_id[row[id_field]] = row
        merged = sorted(by_id.values(), key=sort_key)
        _atomic_write(path, merged, schema)
        written.append(path)
    return written


def _atomic_write(path: Path, rows: list[Record], schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, path)


def write_signal_records(
    records: Iterable[Record], root: str | Path, *, dataset: str = "signals"
) -> list[Path]:
    rows = [_signal_row(record) for record in records]
    return _write_partitioned(
        rows,
        root,
        dataset=dataset,
        schema=SIGNAL_PARQUET_SCHEMA,
        id_field="signal_id",
        partition=lambda row: (
            f"event_date={row['event_date']}",
            f"entity={_safe(str(row['entity_id']))}",
        ),
        sort_key=lambda row: (
            row["entity_id"],
            int(row["window_end_ts_us"]),
            row["signal_type"],
        ),
    )


def write_opportunity_records(
    records: Iterable[Record], root: str | Path, *, dataset: str = "opportunities"
) -> list[Path]:
    rows = [_opportunity_row(record) for record in records]
    return _write_partitioned(
        rows,
        root,
        dataset=dataset,
        schema=OPPORTUNITY_PARQUET_SCHEMA,
        id_field="opportunity_id",
        partition=lambda row: (
            f"strategy={_safe(str(row['strategy']))}",
            f"event_date={row['event_date']}",
        ),
        sort_key=lambda row: (row["strategy"], row["subject"], int(row["computed_ts_us"])),
    )


def read_records(path: str | Path, kind: str) -> list[Record]:
    """Read signal/opportunity rows from a file or a partitioned directory."""
    if kind not in {"signals", "opportunities"}:
        raise ValueError("kind must be 'signals' or 'opportunities'")
    root = Path(path)
    files = sorted(root.rglob("*.parquet")) if root.is_dir() else [root]
    rows: list[Record] = []
    for file in files:
        rows.extend(pq.read_table(file).to_pylist())
    if kind == "signals":
        return [_signal_record(row) for row in rows]
    return [_opportunity_record(row) for row in rows]


def read_signals(path: str | Path) -> list[Record]:
    return read_records(path, "signals")


def read_opportunities(path: str | Path) -> list[Record]:
    return read_records(path, "opportunities")


def load_store(path: str | Path) -> EventStore:
    """Load a serving store from a root containing ``signals/``/``opportunities/``."""
    root = Path(path)
    store = EventStore()
    signals = root / "signals"
    opportunities = root / "opportunities"
    if signals.exists():
        store.upsert_signals(read_signals(signals))
    if opportunities.exists():
        store.upsert_opportunities(read_opportunities(opportunities))
    return store
