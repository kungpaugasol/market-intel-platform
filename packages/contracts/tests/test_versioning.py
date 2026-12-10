"""Schema versioning rule tests."""

from __future__ import annotations

import pytest

from market_intel_contracts import versioning


def test_schema_version_is_valid() -> None:
    assert versioning.validate_schema_version(versioning.SCHEMA_VERSION) == "1.0"


@pytest.mark.parametrize("version", ["1", "1.0.0", "v1.0", "01.0", "1.a", ""])
def test_invalid_schema_versions_rejected(version: str) -> None:
    with pytest.raises(ValueError):
        versioning.validate_schema_version(version)


def test_parse_schema_version() -> None:
    assert versioning.parse_schema_version("2.13") == (2, 13)


def test_compatible_within_major() -> None:
    assert versioning.is_compatible("1.0", "1.3")
    assert versioning.is_compatible("1.3", "1.3")


def test_incompatible_newer_minor() -> None:
    assert not versioning.is_compatible("1.4", "1.3")


def test_incompatible_across_major() -> None:
    assert not versioning.is_compatible("2.0", "1.9")
