"""ID determinism and canonicalization tests."""

from __future__ import annotations

import re
from typing import Any

import pytest

from market_intel_contracts import ids

HEX32 = re.compile(r"^[0-9a-f]{32}$")


def event_kwargs(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "source": "feed-a",
        "entity_id": "AAPL",
        "event_type": "TRADE",
        "event_ts_us": 1_700_000_000_000_000,
        "seq": 1,
    }
    base.update(overrides)
    return base


def test_event_id_is_deterministic() -> None:
    assert ids.event_id(**event_kwargs()) == ids.event_id(**event_kwargs())


def test_event_id_is_32_lowercase_hex() -> None:
    assert HEX32.match(ids.event_id(**event_kwargs()))


def test_event_id_changes_with_seq() -> None:
    assert ids.event_id(**event_kwargs()) != ids.event_id(**event_kwargs(seq=2))


def test_event_id_changes_with_timestamp() -> None:
    assert ids.event_id(**event_kwargs()) != ids.event_id(
        **event_kwargs(event_ts_us=1_700_000_000_000_001)
    )


def test_event_type_is_normalized() -> None:
    assert ids.event_id(**event_kwargs(event_type="trade")) == ids.event_id(
        **event_kwargs(event_type="TRADE")
    )


def test_dedup_key_matches_event_id() -> None:
    assert ids.dedup_key(**event_kwargs()) == ids.event_id(**event_kwargs())


def test_canonical_entity_id_normalizes_symbol() -> None:
    assert ids.canonical_entity_id(" aapl ") == "AAPL"


def test_canonical_entity_id_with_venue() -> None:
    assert ids.canonical_entity_id("aapl", "xnas") == "XNAS:AAPL"


def test_signal_id_is_deterministic_and_model_sensitive() -> None:
    kwargs = {
        "signal_type": "momentum",
        "entity_id": "AAPL",
        "window_end_ts_us": 1_700_000_000_000_000,
        "model_version": "momentum-v1",
    }
    base = ids.signal_id(**kwargs)
    assert base == ids.signal_id(**kwargs)
    assert base != ids.signal_id(**{**kwargs, "model_version": "momentum-v2"})


def test_opportunity_id_is_deterministic() -> None:
    kwargs = {
        "strategy": "xsec-rank",
        "subject": "AAPL",
        "horizon": "1d",
        "computed_ts_us": 1_700_000_000_000_000,
        "model_version": "rank-v1",
    }
    assert ids.opportunity_id(**kwargs) == ids.opportunity_id(**kwargs)


@pytest.mark.parametrize(
    "override",
    [
        {"source": ""},
        {"entity_id": ""},
        {"event_ts_us": 0},
        {"event_ts_us": -5},
        {"seq": -1},
    ],
)
def test_event_id_rejects_invalid_inputs(override: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        ids.event_id(**event_kwargs(**override))
