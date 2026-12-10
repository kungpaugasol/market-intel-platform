# market-intel-platform

Unified quantitative market intelligence platform: a Go ingestion/transport plane
and a Python compute plane that share one set of deterministic contracts. Batch and
streaming runs use the **same** operators, sinks are idempotent by contract ID, and
every performance claim is reproducible from seeded benchmarks.

## Quickstart

```sh
# Prereqs: Python 3.12 + uv, Go 1.26+
make tools          # pinned protoc + protoc-gen-go (once per checkout)
make check          # format, lint, typecheck, unit tests, proto validation
make test           # Python + Go unit tests
make e2e            # cross-package integration (Python + Go)
make bench          # standard benchmarks + baseline regression gate
```

Run the batch pipeline locally (synthetic data, no network):

```sh
uv run python apps/batch-job/main.py \
  --symbols AAPL,MSFT,NVDA --source synthetic --with-analytics
```

Run the streaming compute service against a local Kafka (or use the in-memory bus in
tests):

```sh
COMPUTE_KAFKA_BROKERS=localhost:9092 \
  uv run python apps/compute-service/main.py --once
```

## Architecture

Two planes, one contract:

- **Go (`apps/`, `packages/ingestion`):** feed adapters, normalization, Kafka,
  ClickHouse/Redis sinks, readiness/metrics, serving edge.
- **Python (`packages/{contracts,codec,compute,serving}`):** schemas and IDs,
  codecs, operator IR/compilers, quant operators, shared batch/stream runners, and
  idempotent serving stores.

```
feed -> ingest-worker -> Kafka md.raw -+-> compute-service -> md.signals / md.opportunities
                                       |                     -> md.late (late/poison)
                                       +-> consumer -> ClickHouse + Redis
vendor bars -> batch-job -> Parquet bronze -> shared operators -> Parquet signals/opportunities
```

Key invariants:

- IDs are deterministic (`H(source, entity, type, ts, seq)`, etc.) and exclude wall
  clock time, so replays, duplicate delivery, and batch/stream overlap collapse.
- Kafka offsets commit only after sink writes succeed; retries converge because
  sinks upsert by contract ID.
- Data past the watermark is dead-lettered, never silently applied.

See [`docs/architecture.md`](docs/architecture.md),
[`docs/contracts.md`](docs/contracts.md),
[`docs/operations.md`](docs/operations.md), and
[`docs/migration.md`](docs/migration.md).

## Repository layout

| Path | Contents |
|---|---|
| `packages/contracts` | proto schemas, generated Go/Python bindings, IDs, versioning |
| `packages/codec` | columnar OHLCV codec + versioned container |
| `packages/compute` | IR/DSL/compilers, quant operators, batch/stream runners |
| `packages/ingestion` | Go adapters + Python batch/streaming orchestration |
| `packages/serving` | idempotent stores, sinks, Parquet persistence, read helpers |
| `apps/` | `apex-stream`, `ingest-worker`, `consumer`, `batch-job`, `compute-service` |
| `tests/` | unit, parity, and integration suites (Python + Go) |
| `benchmarks/` | reproducible workloads, harness, baseline + regression gate |

## Testing

```sh
make check   # exhaustive static + unit gate (also runs proto validation)
make test    # unit tests only
make e2e     # integration: batch+stream unification, replay/duplicate, late data,
             # poison pills, sink recovery (Python and Go)
```

Integration coverage lives in `tests/integration` and is selected with the
`integration` pytest marker / Go build tag.

## Benchmarks

`benchmarks/` contains seeded, fingerprinted workloads measured outside their setup
region with GC disabled, nearest-rank percentiles, and a separate `tracemalloc`
pass. Dimensions: end-to-end latency, throughput, memory, codec compression/speed,
and fused vs. unfused operator execution.

| Workload | What it measures |
|---|---|
| `fusion_codegen` vs `fusion_walk`/`fusion_rowwise`/`fusion_eager_vectorized` | fused vs. interpreted/baseline operator paths |
| `pipeline_batch` vs `pipeline_stream` | shared operators over batch vs. micro-batch streaming |
| `e2e_stream_service` | raw protobuf -> compute service -> idempotent sink |
| `codec_encode_ohlcv` / `codec_decode_ohlcv` | codec speed, MiB/s, compression ratio |

`make bench` writes `benchmarks/results/<utc>-standard.json` and compares portable
signals (input fingerprints, fused/stream ratios, codec compression) against
`benchmarks/baseline.json`; correctness mismatches and regressions beyond the
tolerance fail the run. `make bench-quick` is a fast sanity check and
`make bench-update` regenerates the baseline after a reviewed change.

Example standard-profile ratios from the reference dev machine (absolute timings
are machine-specific; treat ratios as the portable signal):

| Comparison | Ratio |
|---|---:|
| codegen vs walk | ~3.1x |
| codegen vs eager-vectorized | ~1.6x |
| codegen vs rowwise | ~1.0x |
| stream vs batch throughput | ~0.14x (more re-evaluation per window) |
| codec compression (raw bytes / encoded) | ~1.56x |

Full methodology and reproducibility notes: [`benchmarks/README.md`](benchmarks/README.md).
