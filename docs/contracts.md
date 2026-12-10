# Contracts

Status: Stage 4 complete.

Source of truth: `packages/contracts/proto/market_intel/v1/contracts.proto`.
Python validators/serializers: `packages/contracts/src/market_intel_contracts/`.
Generated bindings: `packages/contracts/gen/{go,python}/` (committed).
Columnar codec: `packages/codec/`.

Scope: this package models **wire data only** — message schemas, deterministic
IDs, versioning, and validation. Serialization/codecs live in `packages/codec`;
partitioning, storage, and mutable state live in ingestion/serving.

## Messages

| Message | Purpose | Key fields |
|---|---|---|
| `MarketEvent` | Normalized stream event (trade/quote/bar) | `event_id`, `entity_id`, `entity_type`, `event_type`, `event_ts_us`, `ingest_ts_us`, `seq`, `source`, `schema_version`, `payload` (oneof trade/quote/bar) |
| `SignalEvent` | Shared operator output | `signal_id`, `entity_id`, `signal_type`, `value`, `confidence`, `window_start_ts_us`, `window_end_ts_us`, `computed_ts_us`, `watermark_us`, `model_version`, `schema_version`, `upstream_event_ids`, `metadata` |
| `OpportunityEvent` | Ranked actionable output | `opportunity_id`, `strategy`, `subject`, `ranking_score`, `horizon`, `signal_ids`, `rationale`, `computed_ts_us`, `window_start_ts_us`, `window_end_ts_us`, `watermark_us`, `model_version`, `schema_version`, `metadata` |
| `BatchRecord` | Batch counterpart of `MarketEvent` | all market fields + `batch_id`, `run_id` |

## Invariants

- **Time:** all timestamps are UTC epoch **microseconds** (`int64`, `*_us`) and
  must be positive. Human surfaces may render ISO-8601 `...Z`.
- **IDs:** 32-character lowercase hex (SHA-256 prefix). IDs are the deduplication
  keys.
  - `event_id = H(source, entity_id, EVENT_TYPE, event_ts_us, seq)`
  - `signal_id = H(signal_type, entity_id, window_end_ts_us, model_version)`
  - `opportunity_id = H(strategy, subject, horizon, model_version)`
  - Wall-clock `computed_ts_us` is deliberately excluded so the same deterministic
    window is idempotent across replays and batch/stream.
- **Entities:** canonicalized via `canonical_entity_id` (e.g. `AAPL`, `XNAS:AAPL`).
- **Versioning:** `schema_version` is `MAJOR.MINOR`. Within a major version changes
  are additive only; a consumer on `MAJOR.MINOR` can read any `MAJOR.MINOR'` with
  `MINOR' <= MINOR`. A major bump requires a migration (see `docs/migration.md`).
- **Ordering:** per entity by `(event_ts_us, seq, event_id)`. The watermark fires
  when `max(event_ts_us) - allowed_lateness` passes a window end. Late data inside
  the window is upserted; beyond it is dead-lettered to `md.late`.
- **Dedup:** the `*_id` values are the deduplication keys. Downstream layers
  implement idempotent writes keyed on them. `BatchRecord` and `MarketEvent`
  derive the same `event_id`, so backfills and live events collapse.

## Validation

`schema.validate_market_event`, `validate_signal_event`,
`validate_opportunity_event`, and `validate_batch_record` return a list of human
readable errors (empty means valid). Ingest validates before publish; batch
analytics validates before writing. Rule coverage includes positive timestamps,
finite OHLC values, `high >= low`, non-empty IDs/entities, and schema-version
format.

## Wire encoding

- **Go ↔ Python:** `MarketEvent`, `SignalEvent`, and `OpportunityEvent` are
  protobuf. Python helpers live in
  `market_intel_contracts.serialization`; they lazily load the committed bindings
  from `packages/contracts/gen/python`.
- **Determinism:** Python encoders serialize with `deterministic=True`; Go tests
  assert clone/serialize stability. Golden vectors live in
  `packages/contracts/testdata/`:
  - `id_vectors.json` — deterministic ID derivation.
  - `derived_event_vectors.json` — derived-event wire round-trips.
- **Columnar codec:** `packages/codec` encodes OHLCV rows in a versioned
  container (magic/version header, symbol dictionary, bit-packed/delta columns).
  `encode_ohlcv` / `decode_ohlcv` round-trip losslessly for the supported numeric
  range. The codec is an optimization, not a contract: consumers must remain able
  to read plain protobuf/Parquet.

## Code generation

Generated bindings are **committed** under `packages/contracts/gen/` so a fresh
checkout compiles Go consumers without running codegen first. Regeneration uses a
pinned toolchain (`protoc 36.1`, `protoc-gen-go v1.36.12`) installed into
`.tools/` so output is deterministic across machines and CI.

```sh
make tools          # install pinned protoc + protoc-gen-go into ./.tools
make proto          # regenerate Go + Python bindings into packages/contracts/gen
make proto-check    # regenerate to a temp dir and fail on any drift (run in CI)
make proto-validate # parse/resolve check only, no output
```

CI installs the pinned toolchain, runs `make proto-check` (fails if committed
bindings are stale), then `make check`. If you edit a `.proto`, run `make proto`
and commit the regenerated files.

## Compatibility checklist

When changing a contract:

1. Add fields with new tag numbers; never renumber or reuse tags.
2. Keep new fields optional with safe defaults.
3. Bump `MINOR` for additive changes; bump `MAJOR` only with a migration plan.
4. Update `packages/contracts/testdata/` golden vectors and both generated trees.
5. Run `make proto`, `make proto-check`, `make check`, `make e2e`.
