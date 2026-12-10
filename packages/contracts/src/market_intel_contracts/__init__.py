"""Canonical contracts, deterministic IDs, and schema rules for the platform."""

from .ids import (
    canonical_entity_id,
    dedup_key,
    event_id,
    opportunity_id,
    signal_id,
)
from .models import (
    DEFAULT_OPPORTUNITY_MODEL_VERSION,
    DEFAULT_SIGNAL_MODEL_VERSION,
    make_opportunity_event,
    make_signal_event,
)
from .versioning import SCHEMA_VERSION, is_compatible, validate_schema_version

__all__ = [
    "DEFAULT_OPPORTUNITY_MODEL_VERSION",
    "DEFAULT_SIGNAL_MODEL_VERSION",
    "SCHEMA_VERSION",
    "canonical_entity_id",
    "dedup_key",
    "event_id",
    "is_compatible",
    "make_opportunity_event",
    "make_signal_event",
    "opportunity_id",
    "signal_id",
    "validate_schema_version",
]

__version__ = "0.1.0"
