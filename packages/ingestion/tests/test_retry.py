import pytest

from market_intel_ingestion.common.retry import retry_call


def test_success_first_try():
    calls = []
    result = retry_call(lambda: calls.append(1) or "ok", attempts=3, sleep=lambda _: None)
    assert result == "ok"
    assert len(calls) == 1


def test_retries_then_succeeds():
    calls = []
    sleeps = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("transient")
        return 42

    result = retry_call(
        flaky,
        attempts=5,
        base_delay=0.5,
        max_delay=100,
        sleep=sleeps.append,
    )
    assert result == 42
    assert len(calls) == 3
    assert sleeps == [0.5, 1.0]


def test_retry_caps_delay():
    sleeps = []

    def always_fail():
        raise RuntimeError("nope")

    with pytest.raises(RuntimeError):
        retry_call(always_fail, attempts=4, base_delay=1.0, max_delay=3.0, sleep=sleeps.append)
    assert sleeps == [1.0, 2.0, 3.0]


def test_exhaustion_reraises_last_error():
    with pytest.raises(ValueError, match="final"):
        retry_call(
            lambda: (_ for _ in ()).throw(ValueError("final")),
            attempts=2,
            sleep=lambda _: None,
        )


def test_invalid_attempts():
    with pytest.raises(ValueError):
        retry_call(lambda: None, attempts=0)


def test_non_matching_exception_is_not_retried():
    calls = []

    def boom():
        calls.append(1)
        raise KeyError("k")

    with pytest.raises(KeyError):
        retry_call(boom, attempts=3, retry_on=(RuntimeError,), sleep=lambda _: None)
    assert len(calls) == 1
