from __future__ import annotations

import math

import pytest

from market_intel_compute.quant import (
    QuantSpec,
    WindowSpec,
    cross_sectional_rank,
    rolling_correlation,
    rolling_volatility,
    simple_returns,
)


def test_simple_returns_are_aligned_and_finite() -> None:
    out = simple_returns([100.0, 101.0, 99.0])
    assert out[0] is None
    assert out[1] == pytest.approx(0.01)
    assert out[2] == pytest.approx(99.0 / 101.0 - 1.0)


def test_volatility_is_zero_for_constant_returns() -> None:
    values = [100.0 * (1.01**i) for i in range(6)]
    out = rolling_volatility(values, 3)
    assert out[:3] == [None, None, None]
    assert out[3] == pytest.approx(0.0, abs=1e-15)


def test_momentum_and_zscore_known_values() -> None:
    values = [100.0, 110.0, 121.0]
    assert QuantSpec("momentum", 1).apply(values) == [None, pytest.approx(0.1), pytest.approx(0.1)]

    zscores = QuantSpec("zscore", 3).apply([1.0, 2.0, 3.0])
    assert zscores[0] is None
    assert zscores[1] is None
    assert zscores[2] == pytest.approx(1.0)


def test_correlation_of_identical_series_is_one() -> None:
    left = [100.0, 101.0, 102.0, 103.0, 104.0]
    out = rolling_correlation(left, left, 3)
    assert out[:3] == [None, None, None]
    assert out[3] == pytest.approx(1.0)
    assert out[4] == pytest.approx(1.0)


def test_rolling_aggregate_partial_windows() -> None:
    values = [1.0, 2.0, 3.0, 4.0]
    assert QuantSpec("aggregate", 2, aggregate="sum").apply(values) == [
        1.0,
        3.0,
        5.0,
        7.0,
    ]
    assert QuantSpec("aggregate", 2, aggregate="max").apply(values) == [
        1.0,
        2.0,
        3.0,
        4.0,
    ]
    assert QuantSpec("aggregate", 4, aggregate="count").apply(values) == [
        1.0,
        2.0,
        3.0,
        4.0,
    ]


def test_quant_spec_history_and_validation() -> None:
    assert QuantSpec("returns", 1).required_history == 2
    assert QuantSpec("volatility", 5).required_history == 6
    assert QuantSpec("zscore", 5).required_history == 5
    assert QuantSpec("aggregate", 5).required_history == 5
    with pytest.raises(ValueError):
        QuantSpec("nope", 1)
    with pytest.raises(ValueError):
        QuantSpec("correlation", 3)


def test_window_spec_rolling_bounds() -> None:
    window = WindowSpec(3)
    assert [window.start_index(i) for i in range(5)] == [0, 0, 0, 1, 2]
    assert WindowSpec(2, kind="tumbling").start_index(3) == 2
    with pytest.raises(ValueError):
        WindowSpec(0)


def test_cross_sectional_rank_is_deterministic_and_tie_aware() -> None:
    scores = {"b": 2.0, "a": 1.0, "c": 2.0}
    # Default ascending means smaller raw scores are better (score 1.0).
    assert cross_sectional_rank(scores) == {"a": 1.0, "b": 0.25, "c": 0.25}
    # Descending means larger raw scores are better.
    assert cross_sectional_rank(scores, ascending=False) == {
        "a": 0.0,
        "b": 0.75,
        "c": 0.75,
    }
    assert cross_sectional_rank({"only": 5.0}) == {"only": 0.0}
    assert cross_sectional_rank({}) == {}
    with pytest.raises(ValueError):
        cross_sectional_rank({"bad": math.nan})
