# Stage 4 benchmarks

Reproducible micro/macro benchmarks for the compute, fusion, streaming,
end-to-end service, and codec paths. Results are JSON reports containing latency
percentiles, throughput, Python-allocation memory, input fingerprints, codec
compression, runtime/hardware metadata, and fusion/stream comparisons.

## Running

```sh
# Standard run + committed-baseline regression gate
# (writes benchmarks/results/<utc>-standard.json)
make bench

# Fast sanity run, no report file, no gate
make bench-quick

# Regenerate the committed baseline after a reviewed change
make bench-update

# Full run with a label/notes for a specific machine
PYTHONHASHSEED=0 taskset -c 0-3 uv run python -m benchmarks.run \
  --profile full --label workstation-01 \
  --notes "performance governor, turbo off, no containers"

# Compare an existing report profile against a baseline explicitly
PYTHONHASHSEED=0 uv run python -m benchmarks.run \
  --profile standard --baseline benchmarks/baseline.json \
  --regression-tolerance 0.5
```

Profiles:

| Profile | Fusion events | Pipeline | Codec rows | Iterations | Warmup |
|---|---:|---:|---:|---:|---:|
| `quick` | 50,000 | 2 × 80 | 2,000 | 10 | 2 |
| `standard` | 500,000 | 6 × 400 | 50,000 | 40 | 5 |
| `full` | 2,000,000 | 12 × 1,500 | 250,000 | 100 | 10 |

## Methodology

- **Latency:** one `time.perf_counter_ns()` sample per iteration. Setup and
  compilation happen once outside the timed region. GC is disabled during the
  timed loop. Reported p50/p95/p99 use nearest-rank percentiles.
- **Throughput:** `events × iterations / measured_seconds`. Codec rows also
  report MiB/s based on the encoded byte size.
- **Memory:** a separate `tracemalloc` pass. `steady` is retained Python
  allocation after a warmup run and GC; `peak` is the peak traced allocation
  during one run. This intentionally excludes native allocations, so codec
  memory is Python-side only. Metadata also records process-wide max RSS for
  platform-level cross-checking.
- **Fusion:** compares precompiled `codegen` vs interpreted `walk` vs independent
  `rowwise` and `eager_vectorized` baselines on identical fixed arrays. Numeric
  outputs are checked against the rowwise reference.
- **Streaming:** compares `pipeline_batch` (shared `compute_pipeline`) against a
  fresh `StreamProcessor` fed in fixed micro-batches. Outputs are compared by
  final unique contract IDs, matching idempotent sink semantics.
- **End-to-end:** `e2e_stream_service` serializes records to protobuf, publishes
  through the in-memory Kafka stand-in, runs `ComputeService`, and upserts into an
  `EventStore`. Setup/teardown is intentionally inside the timed region because a
  full request path includes it; the sink digest must equal the shared-pipeline
  digest.
- **Codec:** reports encode/decode latency, MiB/s throughput, encoded bytes,
  bytes/row, and compression ratio against the raw 48-byte-per-row representation.
- **Fixed inputs:** every workload uses a fixed seed and records a SHA-256
  fingerprint of its inputs in the report. Two runs with the same profile must
  produce identical fingerprints.

## Tolerances

Numeric verification uses `rel=1e-12`, `abs=1e-9`. Timing stability warnings are
raised when the coefficient of variation exceeds `0.10` or `p99/p50` exceeds
`10×`. Correctness mismatches always fail the run unless `--allow-mismatch` is
passed.

## Baseline and regression gate

`benchmarks/baseline.json` stores only portable signals: input fingerprints,
fused-vs-unfused and stream-vs-batch ratios, and codec compression. `make bench`
compares the current standard run against it:

- **Fingerprints** must match exactly (proves identical fixed inputs).
- **Ratios/metrics** may drift down by at most `--regression-tolerance` (default
  50%) relative to the baseline before the gate fails.
- Absolute latency is never gated because it is machine-specific.
- A profile mismatch skips the gate with a warning instead of failing.

Use `--allow-regression` to report failures without a non-zero exit. Regenerate the
baseline with `make bench-update` only after an intentional, reviewed change.

## Reproducibility notes

Record and pin the following with any published numbers (the JSON already
captures them):

- git commit and dirty-tree state
- Python/Go versions and package versions
- CPU model, core count, affinity mask, total memory, governor, load average
- `PYTHONHASHSEED=0` and other thread-count environment variables
- CPU affinity (`taskset -c ...`) and whether turbo/SMT/containers were involved

Run on an otherwise idle machine, warm caches, and compare medians across at
least three invocations. Treat absolute latency as machine-specific; treat
fused-vs-unfused and stream-vs-batch ratios as the portable signals.
