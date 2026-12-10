"""Batch sources. Synthetic by default so CI never depends on a vendor."""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from datetime import date, timedelta

__all__ = ["Bar", "SyntheticSource", "YFinanceSource"]


@dataclass(frozen=True)
class Bar:
    symbol: str
    date: date
    open: float
    high: float
    low: float
    close: float
    volume: float
    interval: str = "1d"


def _trading_days(start: date, end: date) -> list[date]:
    days: list[date] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:  # Mon-Fri
            days.append(cur)
        cur += timedelta(days=1)
    return days


class SyntheticSource:
    """Deterministic pseudo-OHLCV, stable across runs for the same symbol/day."""

    def __init__(self, base_price: float = 100.0) -> None:
        self.base_price = base_price

    def _seed(self, symbol: str) -> int:
        return int.from_bytes(hashlib.sha256(symbol.encode()).digest()[:8], "big")

    def fetch(self, symbol: str, start: date, end: date) -> list[Bar]:
        seed = self._seed(symbol)
        bars: list[Bar] = []
        for i, day in enumerate(_trading_days(start, end)):
            wave = math.sin((seed % 360 + i * 7) * math.pi / 180.0)
            close = self.base_price + wave * 5.0
            open_ = close - wave * 0.5
            high = max(open_, close) + 1.0
            low = min(open_, close) - 1.0
            volume = 10_000.0 + (seed % 1000) + i * 13
            bars.append(
                Bar(
                    symbol=symbol,
                    date=day,
                    open=round(open_, 6),
                    high=round(high, 6),
                    low=round(low, 6),
                    close=round(close, 6),
                    volume=volume,
                )
            )
        return bars


class YFinanceSource:
    """Optional live source. ``yfinance`` is imported lazily on first use."""

    def __init__(self) -> None:
        try:
            import yfinance  # noqa: F401
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise RuntimeError(
                "yfinance is not installed; use SyntheticSource or install yfinance"
            ) from exc

    def fetch(self, symbol: str, start: date, end: date) -> list[Bar]:
        import yfinance as yf  # pragma: no cover - optional dependency

        frame = yf.Ticker(symbol).history(
            start=start.isoformat(),
            end=(end + timedelta(days=1)).isoformat(),
            auto_adjust=False,
        )
        bars: list[Bar] = []
        for index, row in frame.iterrows():  # pragma: no cover - optional dependency
            bars.append(
                Bar(
                    symbol=symbol,
                    date=index.date(),
                    open=float(row["Open"]),
                    high=float(row["High"]),
                    low=float(row["Low"]),
                    close=float(row["Close"]),
                    volume=float(row["Volume"]),
                )
            )
        return bars
