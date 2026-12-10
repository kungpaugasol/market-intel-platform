"""Environment-driven batch configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True)
class BatchConfig:
    bronze_root: Path
    dataset: str = "batch_records"
    universe_path: Path | None = None
    slack_webhook_url: str | None = None
    max_retries: int = 3
    retry_base_seconds: float = 0.5
    retry_max_seconds: float = 8.0
    allowed_lateness_us: int = 0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> BatchConfig:
        universe = os.getenv("UNIVERSE_PATH")
        return cls(
            bronze_root=Path(os.getenv("BRONZE_ROOT", "data/bronze")),
            dataset=os.getenv("BRONZE_DATASET", "batch_records"),
            universe_path=Path(universe) if universe else None,
            slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL") or None,
            max_retries=_env_int("BATCH_MAX_RETRIES", 3),
            retry_base_seconds=_env_float("BATCH_RETRY_BASE_SECONDS", 0.5),
            retry_max_seconds=_env_float("BATCH_RETRY_MAX_SECONDS", 8.0),
            allowed_lateness_us=_env_int("BATCH_ALLOWED_LATENESS_US", 0),
            log_level=os.getenv("BATCH_LOG_LEVEL", "INFO"),
        )
