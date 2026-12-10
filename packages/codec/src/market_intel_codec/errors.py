"""Codec error hierarchy.

All failures raised deliberately by this package derive from :class:`CodecError`
so callers (and the encoder selector) can tell an expected "this encoder does
not apply" failure apart from an unexpected programming bug.
"""

from __future__ import annotations


class CodecError(ValueError):
    """Base class for all recoverable codec failures."""


class EncodingError(CodecError):
    """A value could not be encoded with the requested encoder."""


class ContainerError(CodecError):
    """The container bytes are malformed."""


class TruncatedContainerError(ContainerError):
    """The container is shorter than its own header declares."""


class UnsupportedContainerVersion(ContainerError):
    """The container format version is not supported by this decoder."""


class SelectorError(CodecError):
    """No encoder could represent a column."""
