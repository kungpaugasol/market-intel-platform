"""Ingestion helpers shared by the streaming (Go) and batch (Python) planes.

The Go services under ``packages/ingestion``/``apps`` own the streaming path;
this Python package owns the batch vendor ingestion and Parquet bronze writer.
"""

__all__ = ["__version__"]

__version__ = "0.2.0"
