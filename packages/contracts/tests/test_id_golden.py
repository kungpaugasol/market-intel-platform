"""Shared golden vectors for deterministic IDs.

Both the Python library and the Go ``marketintel`` package read
``packages/contracts/testdata/id_vectors.json``. These vectors are the single
source of truth that keeps streaming (Go) and batch (Python) derivations from
drifting.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from market_intel_contracts import ids

VECTORS_PATH = Path(__file__).resolve().parents[1] / "testdata" / "id_vectors.json"


def load_vectors() -> dict[str, Any]:
    with VECTORS_PATH.open(encoding="utf-8") as fh:
        return json.load(fh)


VECTORS = load_vectors()


def test_vectors_version() -> None:
    assert VECTORS["version"] == 1


def test_event_id_golden() -> None:
    assert VECTORS["event_id"], "golden vectors must not be empty"
    for case in VECTORS["event_id"]:
        kwargs = {
            "source": case["source"],
            "entity_id": case["entity_id"],
            "event_type": case["event_type"],
            "event_ts_us": case["event_ts_us"],
            "seq": case["seq"],
        }
        assert ids.event_id(**kwargs) == case["expected"], kwargs
        # dedup_key is an alias and must stay byte-identical.
        assert ids.dedup_key(**kwargs) == case["expected"], kwargs


def test_signal_id_golden() -> None:
    assert VECTORS["signal_id"], "golden vectors must not be empty"
    for case in VECTORS["signal_id"]:
        kwargs = {
            "signal_type": case["signal_type"],
            "entity_id": case["entity_id"],
            "window_end_ts_us": case["window_end_ts_us"],
            "model_version": case["model_version"],
        }
        assert ids.signal_id(**kwargs) == case["expected"], kwargs


def test_opportunity_id_golden() -> None:
    assert VECTORS["opportunity_id"], "golden vectors must not be empty"
    for case in VECTORS["opportunity_id"]:
        kwargs = {
            "strategy": case["strategy"],
            "subject": case["subject"],
            "horizon": case["horizon"],
            "computed_ts_us": case["computed_ts_us"],
            "model_version": case["model_version"],
        }
        assert ids.opportunity_id(**kwargs) == case["expected"], kwargs


def test_canonical_entity_id_golden() -> None:
    assert VECTORS["canonical_entity_id"], "golden vectors must not be empty"
    for case in VECTORS["canonical_entity_id"]:
        venue = case["venue"]
        got = (
            ids.canonical_entity_id(case["symbol"])
            if venue is None
            else ids.canonical_entity_id(case["symbol"], venue)
        )
        assert got == case["expected"], case


@pytest.mark.parametrize("case", VECTORS["invalid"]["event_id"])
def test_invalid_event_id_golden(case: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        ids.event_id(**case)


@pytest.mark.parametrize("case", VECTORS["invalid"]["canonical_entity_id"])
def test_invalid_canonical_entity_id_golden(case: dict[str, Any]) -> None:
    venue = case["venue"]
    with pytest.raises(ValueError):
        if venue is None:
            ids.canonical_entity_id(case["symbol"])
        else:
            ids.canonical_entity_id(case["symbol"], venue)
