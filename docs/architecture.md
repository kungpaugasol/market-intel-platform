# Architecture

Status: Stage 4 complete. All package boundaries below are implemented and
covered by unit, parity, integration, and benchmark suites.

## Two execution planes

The platform is split into two planes that communicate **only** through the
canonical contracts in `packages/contracts`:

- **Ingestion & transport plane (Go):** feed adapters, normalization, Kafka
  producers/consumers, ClickHouse/Redis sinks, readiness, metrics, and the
  serving edge (`apps/*`). Chosen for predictable throughput and low GC pressure.
- **Compute & intelligence plane (Python):** codecs, operator IR/compilers,
  quant operators, signal/opportunity models, and both batch and streaming
  runners. The **same** pure operators run in both runners to guarantee parity.

`packages/codec` is intentionally separate from `packages/contracts`: contracts
own schemas, deterministic IDs, and versioning; codecs own the columnar wire
format and may evolve independently as long as the contract surface is stable.

## Layout

```
packages/
  contracts/   proto schemas, generated bindings, deterministic IDs, versioning
  codec/       columnar/bit-packing codecs + container format
  compute/     IR, DSL, compilers, quant operators, stream/batch runners
  ingestion/   Go adapters + Python batch/streaming orchestration
  serving/     idempotent stores, sinks, Parquet persistence, read helpers
apps/          service entrypoints (apex-stream, ingest-worker, consumer, ...)
benchmarks/    reproducible latency/throughput/memory/fusion/codec suite
tests/         unit, parity, and Python/Go integration suites
docs/          architecture, contracts, operations, migration
scripts/       pinned proto codegen + drift validation
```

## Streaming path

1. `ingest-worker` reads length-delimited `MarketEvent` protobuf from a TCP feed
   (or stdin), normalizes entity IDs, assigns the deterministic `event_id`, stamps
   `ingest_ts_us`, classifies late events with the watermark, and publishes to
   Kafka `md.raw` keyed by `entity_id` for per-entity ordering.
2. `compute-service` consumes `md.raw` with at-least-once semantics. The
   `StreamProcessor` appends accepted records, advances a monotonic watermark
   (`max(event_ts_us) - allowed_lateness`), and runs the shared signal/opportunity
   operators. Only new or corrected outputs are emitted.
3. Outputs are written to idempotent sinks and published to `md.signals` /
   `md.opportunities`. Records below the watermark, and undecodable poison pills,
   are dead-lettered to `md.late`.
4. `consumer` sinks `md.raw` into ClickHouse (`ReplacingMergeTree` ordered by
   `event_id`) and Redis (latest event per entity). Offsets commit only after every
   writer succeeds, so a failed sink is retried rather than skipped.

## Batch path

1. `batch-job` fetches vendor bars (synthetic by default, no network in CI) and
   writes partitioned Parquet bronze records. Each row derives the same
   `event_id` a live event would, so backfills and live traffic collapse.
2. Batch analytics reads bronze Parquet, runs the same `compute_pipeline` as the
   streaming service, and writes partitioned `signals/` and `opportunities/`
   Parquet.
3. `market_intel_serving` loads either Parquet output or streaming JSONL into the
   same idempotent `EventStore`, so both planes expose one read model.

## Storage model

| Store | Data | Idempotency key | Notes |
|---|---|---|---|
| Kafka `md.raw` | `MarketEvent` | `event_id` | keyed by entity, at-least-once |
| Kafka `md.signals`/`md.opportunities` | derived events | `signal_id`/`opportunity_id` | idempotent upserts downstream |
| Kafka `md.late` | late/poison records | ingestion offset | dead-letter inspection |
| ClickHouse `market_events` | raw events | `event_id` | `ReplacingMergeTree(ingest_ts_us)` |
| Redis `market:events:last:<entity>` | latest event | `(event_ts_us, seq, event_id)` | atomic Lua compare-and-set |
| Parquet bronze | batch records | `event_id` | partitioned by date/entity |
| Parquet signals/opportunities | derived events | contract IDs | atomic file replace |
| `EventStore` / `JsonlSink` | serving read model | contract IDs | newest `computed_ts_us` wins |

## Delivery and failure semantics

- **At-least-once:** Kafka offsets advance only after the sink write succeeds.
  A failed sink leaves the offset uncommitted; a same-group restart replays the
  batch and converges because sinks upsert by contract ID.
- **Deterministic IDs:** `event_id`, `signal_id`, and `opportunity_id` exclude
  wall-clock time, so replays, duplicate delivery, and batch/stream overlap are
  idempotent.
- **Late data:** below the watermark is dead-lettered, never silently dropped into
  the live window. Within-lateness out-of-order data is accepted and upserted.
- **Poison pills:** undecodable records are dead-lettered without blocking the
  healthy records in the same fetch.

## Testing and benchmarking

- `packages/*/tests`: unit and golden-vector coverage per package.
- `tests/parity`: stream-vs-batch parity on identical inputs and watermarks.
- `tests/integration`: batch+stream unification, replay/duplicate delivery,
  late-data beyond the watermark, poison pills, and sink recovery (Python + Go).
- `benchmarks/`: seeded, fingerprinted workloads for end-to-end latency,
  throughput, memory, codec compression/speed, and fused-vs-unfused operator
  execution. Results gate on portable ratios against a committed baseline.

See `docs/contracts.md`, `docs/operations.md`, and `docs/migration.md` for the
wire contract, runbooks, and migration path.
