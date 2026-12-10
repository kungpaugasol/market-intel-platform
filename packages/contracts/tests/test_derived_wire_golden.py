"""Cross-runtime golden vectors for derived contract records.

Both this suite and ``packages/contracts/go/marketintel/derived_wire_test.go``
read ``testdata/derived_event_vectors.json``. Matching IDs, field values, and
deterministic protobuf bytes proves the Go and Python runtimes agree on the
SignalEvent/OpportunityEvent schema and wire layout.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from market_intel_contracts import schema
from market_intel_contracts.models import make_opportunity_event, make_signal_event
from market_intel_contracts.serialization import (
    decode_opportunity_event,
    decode_signal_event,
    encode_opportunity_event,
    encode_signal_event,
)

VECTORS_PATH = Path(__file__).resolve().parents[1] / "testdata" / "derived_event_vectors.json"
VECTORS: dict[str, Any] = json.loads(VECTORS_PATH.read_text(encoding="utf-8"))


def _assert_round_trip(record: dict[str, Any], decoded: dict[str, Any]) -> None:
    for key, value in record.items():
        assert decoded[key] == value, key


def test_signal_event_wire_golden() -> None:
    vector = VECTORS["signal_event"]
    record = make_signal_event(**vector["fields"])

    assert record["signal_id"] == vector["expected_id"]
    assert schema.validate_signal_event(record) == []
    assert encode_signal_event(record).hex() == vector["expected_wire_hex"]

    decoded = decode_signal_event(bytes.fromhex(vector["expected_wire_hex"]))
    _assert_round_trip(record, decoded)
    assert schema.validate_signal_event(decoded) == []


def test_opportunity_event_wire_golden() -> None:
    vector = VECTORS["opportunity_event"]
    record = make_opportunity_event(**vector["fields"])

    assert record["opportunity_id"] == vector["expected_id"]
    assert schema.validate_opportunity_event(record) == []
    assert encode_opportunity_event(record).hex() == vector["expected_wire_hex"]

    decoded = decode_opportunity_event(bytes.fromhex(vector["expected_wire_hex"]))
    _assert_round_trip(record, decoded)
    assert schema.validate_opportunity_event(decoded) == []
