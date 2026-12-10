"""Schema versioning rules.

Versions are ``MAJOR.MINOR`` strings. Within a major version, changes are
additive only (new optional fields, new enum values that keep 0 unspecified).
A major bump signals a breaking change requiring a migration.
"""

from __future__ import annotations

import re

SCHEMA_VERSION = "1.0"

_VERSION_RE = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)$")


def parse_schema_version(version: str) -> tuple[int, int]:
    """Return ``(major, minor)`` for a ``MAJOR.MINOR`` string."""
    if not isinstance(version, str):
        raise ValueError(f"schema_version must be a string, got {type(version).__name__}")
    match = _VERSION_RE.match(version)
    if match is None:
        raise ValueError(f"invalid schema_version {version!r}; expected 'MAJOR.MINOR'")
    return int(match.group(1)), int(match.group(2))


def validate_schema_version(version: str) -> str:
    """Validate and return ``version`` unchanged, raising on malformed input."""
    parse_schema_version(version)
    return version


def major(version: str) -> int:
    return parse_schema_version(version)[0]


def minor(version: str) -> int:
    return parse_schema_version(version)[1]


def is_compatible(produced: str, consumed: str) -> bool:
    """Return True if a consumer on ``consumed`` can read data at ``produced``.

    Compatible when the major versions match and the produced minor is not
    newer than the consumed minor (additive-only within a major).
    """
    produced_major, produced_minor = parse_schema_version(produced)
    consumed_major, consumed_minor = parse_schema_version(consumed)
    if produced_major != consumed_major:
        return False
    return produced_minor <= consumed_minor
