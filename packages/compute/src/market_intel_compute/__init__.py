"""Operator IR, DSL, compilers, and shared batch/stream runners."""

from .compilers import compile_codegen, compile_graph, compile_walk
from .dsl import Col
from .ir import FilterOp, Graph, MalformedGraphError, MapOp, ReduceOp, SourceOp, collect_chain
from .presets import default_opportunity_specs, default_signal_specs
from .quant import QuantSpec, WindowSpec, cross_sectional_rank
from .runners import RecordStream
from .signals import (
    OpportunitySpec,
    SignalSpec,
    compute_opportunities,
    compute_pipeline,
    compute_signals,
    partition_by_watermark,
    prepare_records,
)
from .streaming import ProcessResult, StreamProcessor

__all__ = [
    "Col",
    "FilterOp",
    "Graph",
    "MalformedGraphError",
    "MapOp",
    "OpportunitySpec",
    "ProcessResult",
    "QuantSpec",
    "RecordStream",
    "ReduceOp",
    "SignalSpec",
    "SourceOp",
    "StreamProcessor",
    "WindowSpec",
    "collect_chain",
    "compile_codegen",
    "compile_graph",
    "compile_walk",
    "compute_opportunities",
    "compute_pipeline",
    "compute_signals",
    "cross_sectional_rank",
    "default_opportunity_specs",
    "default_signal_specs",
    "partition_by_watermark",
    "prepare_records",
]

__version__ = "0.2.0"
