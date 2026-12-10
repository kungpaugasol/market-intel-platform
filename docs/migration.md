# Migration

Status: Stage 4 complete. This document explains how to move an existing market
data pipeline onto this platform without data loss or double counting.

## Guiding principles

1. **Contracts first.** Land `packages/contracts` before moving traffic so both
   old and new paths derive the same deterministic IDs.
2. **Shadow, then cut over.** Run the new path in parallel, compare outputs by
   contract ID, and only then move producers/consumers.
3. **Idempotency everywhere.** Every sink upserts by `event_id` / `signal_id` /
   `opportunity_id`, so overlap between old and new paths converges.
4. **No in-place schema breaks.** Additive changes are minor versions; anything
   breaking needs a new major version plus a dual-read/dual-write window.

## Migration stages

### 1. Freeze the contract

- Pick the target `MAJOR.MINOR` and publish it in
  `packages/contracts/proto/market_intel/v1/contracts.proto`.
- Regenerate bindings (`make proto`) and commit `packages/contracts/gen/` and the
  golden vectors in `packages/contracts/testdata/`.
- Migrate adapters to emit `MarketEvent` with canonical entity IDs and the
  deterministic `event_id` formula in `docs/contracts.md`.

### 2. Mirror ingestion

- Run `ingest-worker` against the same feed in shadow mode, publishing to a new
  `md.raw` topic keyed by `entity_id`.
- Compare old vs new `event_id` sets per time window. Counts and hashes must match
  before proceeding; investigate any drift in normalization or timestamps.
- Point the existing consumer at both stores if needed; ClickHouse deduplicates by
  `event_id` and Redis keeps the newest `(event_ts_us, seq, event_id)`.

### 3. Bring up serving sinks

- Create the ClickHouse `market_events` table (`ReplacingMergeTree(ingest_ts_us)`
  ordered by `event_id`) and the Redis latest-event keys.
- Replay `md.raw` from the earliest retained offset into the new sinks. Replays
  are idempotent, so a partial or repeated backfill is safe.
- Validate row counts and per-entity latest values against the old pipeline.

### 4. Validate compute parity

- Run the batch path over historical bars
  (`uv run python apps/batch-job/main.py --with-analytics`) and the streaming path
  over the same records in shadow mode.
- Use `tests/parity` and `make e2e` as the acceptance gate: identical signal and
  opportunity IDs, values within `1e-12`, and identical late-record sets for the
  same watermark.
- Keep model/schema versions explicit (`model_version`, `schema_version`) so old
  and new outputs coexist during comparison.

### 5. Cut over

- Switch producers to the new feed/normalizer.
- Start `compute-service` with the production consumer group and
  `COMPUTE_ALLOWED_LATENESS_US` tuned to observed skew.
- Switch dashboards/consumers to `md.signals` and `md.opportunities`, then retire
  the old derived tables after the agreed overlap window.

### 6. Reconcile and retire

- Run a final batch reconciliation over the overlap interval; deduplicate on
  contract IDs.
- Remove old topics/tables only after a successful reconciliation and a rollback
  window. Keep the schema version documented in `docs/contracts.md`.

## Schema version migrations

- **Minor bump (`1.x` → `1.y`):** additive fields only. New readers tolerate
  old writers; deploy readers first, then writers.
- **Major bump (`1.x` → `2.0`):** new ID inputs or removed/renamed fields. Run a
  dual-write/dual-read window, backfill using the new derivation, then switch
  consumers. Never renumber protobuf tags.

## Codec format migrations

`packages/codec` is an optimization over the contract, not the contract itself.
If the container format changes:

1. Bump the codec container version.
2. Keep the previous decoder available for at least one release.
3. Re-encode archived data offline; the serving path can always fall back to
   protobuf/Parquet.

## Rollback

- Because IDs are deterministic and sinks are idempotent, rolling back to the old
  path does not corrupt new stores; overlapping writes collapse.
- If `compute-service` emits incorrect windows, stop it, keep offsets uncommitted,
  fix/roll back the operator version, and replay. Do not advance offsets past
  unprocessed data.
- For batch, re-run the deterministic backfill after fixing the transform; the
  Parquet writer replaces rows by `event_id` with the newest `ingest_ts_us`.

## Acceptance checklist

- [ ] `make check` passes (format, lint, types, unit, proto).
- [ ] `make e2e` passes (batch/stream unification, replay, late data, sink recovery).
- [ ] `make bench` passes the baseline gate with reviewed ratios.
- [ ] `make proto-check` reports no committed-binding drift.
- [ ] Shadow-window ID/value reconciliation signed off.
