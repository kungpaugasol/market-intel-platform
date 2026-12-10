"""Small, injectable exponential-backoff retry helper."""

from __future__ import annotations

import time
from collections.abc import Callable


def retry_call[T](
    fn: Callable[..., T],
    *args,
    attempts: int = 3,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
    sleep: Callable[[float], None] = time.sleep,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    on_retry: Callable[[int, BaseException, float], None] | None = None,
    **kwargs,
) -> T:
    """Call ``fn`` retrying transient failures with exponential backoff.

    The final failure is re-raised unchanged so callers keep the original
    traceback. ``sleep`` is injectable so tests do not actually wait.
    """
    if attempts < 1:
        raise ValueError(f"attempts must be >= 1, got {attempts}")
    if base_delay < 0 or max_delay < 0:
        raise ValueError("retry delays must be non-negative")

    last_exc: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            return fn(*args, **kwargs)
        except retry_on as exc:  # noqa: PERF203 - retry boundary is intentional
            last_exc = exc
            if attempt == attempts:
                break
            delay = min(max_delay, base_delay * (2 ** (attempt - 1)))
            if on_retry is not None:
                on_retry(attempt, exc, delay)
            if delay:
                sleep(delay)

    if last_exc is None:  # pragma: no cover - unreachable by construction
        raise RuntimeError("retry_call exhausted without capturing an exception")
    raise last_exc
