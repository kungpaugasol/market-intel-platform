# Operations

Status: Stage 4 complete. This is the runbook for local development, CI, and a
single-region deployment of the platform.

## Prerequisites

- Python 3.12 and `uv`
- Go matching `go.mod` (1.26+)
- Optional local Kafka, ClickHouse, and Redis for live streaming/serving
- `make tools` once per checkout to install the pinned protobuf toolchain

## Common commands

| Command | What it does |
|---|---|
| `make check` | format, lint, typecheck, unit tests, proto validation |
| `make test` | Python (non-integration) + Go unit tests |
| `make e2e` | Python integration (`-m integration`) + Go integration tag |
| `make bench` | standard benchmark suite, writes a JSON report, gates on baseline |
| `make bench-quick` | fast sanity benchmark, no report, no gate |
| `make bench-update` | regenerate `benchmarks/baseline.json` from a standard run |
| `make proto` / `make proto-check` | regenerate / verify committed bindings |
| `make fmt` | apply Ruff + gofmt formatting |

## Configuration

Go services read environment variables through `packages/ingestion/config`:

| Variable | Default | Purpose |
|---|---|---|
| `APEX_HOST` / `APEX_PORT` | `0.0.0.0` / `8080` | serving edge bind address |
| `APEX_KAFKA_BROKERS` | `localhost:9092` | comma-separated brokers |
| `APEX_KAFKA_TOPIC` | `md.raw` | ingestion/consumer topic |
| `APEX_KAFKA_GROUP` | `market-intel-consumer` | consumer group |
| `APEX_FEED_NETWORK` / `APEX_FEED_ADDR` | `tcp` / empty | live feed; empty reads stdin |
| `APEX_INGEST_BATCH_SIZE` | `100` | publish batch size |
| `APEX_INGEST_FLUSH_INTERVAL` | `1s` | max time before flushing a partial batch |
| `APEX_ALLOWED_LATENESS` | `1s` | watermark lag |
| `APEX_SCHEMA_VERSION` | `1.0` | emitted `schema_version` |
| `APEX_READY_CHECK_STORES` | `false` | ping Redis/ClickHouse from `/ready` |
| `APEX_REDIS_ADDR` / `APEX_REDIS_PASSWORD` / `APEX_REDIS_DB` | `localhost:6379` / — / `0` | latest-event cache |
| `APEX_REDIS_KEY_PREFIX` | `market:` | Redis key prefix |
| `APEX_CLICKHOUSE_DSN` / `APEX_CLICKHOUSE_TABLE` | `clickhouse://localhost:9000` / `market_events` | raw event store |
| `APEX_CLICKHOUSE_MAX_OPEN_CONNS` / `MAX_IDLE_CONNS` / `CONN_MAX_LIFETIME` / `DIAL_TIMEOUT` | `8` / `4` / `1h` / `5s` | pool tuning |
| `APEX_LOG_LEVEL` / `APEX_LOG_FORMAT` | `info` / `json` | structured logging |

Python batch/stream config:

| Variable | Default | Purpose |
|---|---|---|
| `BRONZE_ROOT` | `data/bronze` | Parquet root for bronze and derived datasets |
| `BRONZE_DATASET` | `batch_records` | bronze dataset directory |
| `UNIVERSE_PATH` | — | optional symbol universe file |
| `BATCH_MAX_RETRIES` | `3` | vendor fetch attempts |
| `BATCH_RETRY_BASE_SECONDS` / `BATCH_RETRY_MAX_SECONDS` | `0.5` / `8` | exponential backoff bounds |
| `BATCH_ALLOWED_LATENESS_US` | `0` | batch watermark slack |
| `BATCH_LOG_LEVEL` | `INFO` | batch logging |
| `COMPUTE_KAFKA_BROKERS` | empty | compute service brokers (empty = no-op) |
| `COMPUTE_KAFKA_GROUP` | `md-compute` | compute consumer group |
| `COMPUTE_ALLOWED_LATENESS_US` | `0` | streaming watermark slack |
| `COMPUTE_OUTPUT_DIR` | `data/serving` | JSONL sink directory |

## Kafka topics

| Topic | Producer | Consumer | Contract |
|---|---|---|---|
| `md.raw` | `ingest-worker` | `compute-service`, `consumer` | `MarketEvent` |
| `md.signals` | `compute-service` | serving/analytics | `SignalEvent` |
| `md.opportunities` | `compute-service` | serving/analytics | `OpportunityEvent` |
| `md.late` | `compute-service` | ops tooling | JSON late/poison records |

Use `entity_id` as the message key so all events for an entity share a partition
and therefore an order.

## Health, readiness, metrics

`apex-stream` exposes:

- `GET /health` — process liveness (`{"status":"healthy"}`).
- `GET /ready` — readiness; returns `503` and per-check details when a registered
  store check fails. Enable store checks with `APEX_READY_CHECK_STORES=true`.
- `GET /metrics` — Prometheus text exposition (HTTP + ingestion/consumer
  counters/gauges).

`ingest-worker`, `consumer`, and `compute-service` log structured shutdown/startup
records and exit non-zero on configuration or fatal downstream errors.

## Runbooks

### No signals are appearing

1. Confirm `md.raw` is receiving messages (`ingest-worker` logs published counts).
2. Check `compute-service` for decode errors; poison pills are copied to
   `md.late` and counted as `decode_errors`.
3. Confirm `COMPUTE_ALLOWED_LATENESS_US` is not so small that most data is
   classified late.
4. Verify the consumer group offset is advancing; a failing sink prevents commit.

### Duplicate or stale values

Contract IDs are dedup keys across every layer. If a downstream still shows
duplicates:

1. Check the sink is writing with the contract ID as its key.
2. For Redis, confirm the atomic `(event_ts_us, seq, event_id)` compare-and-set is
   in use; replays of older records must be no-ops.
3. For ClickHouse, confirm the table is `ReplacingMergeTree(ingest_ts_us)` ordered
   by `event_id`.

### Sink or store outage

- `consumer` commits Kafka offsets only after all writers succeed. On a store
  outage it returns an error and does not advance the offset; restart or replay
  once the store recovers.
- `compute-service` likewise commits after its sinks succeed. A failed sink leaves
  the offset uncommitted; a same-group restart replays the batch. Because sinks
  upsert by contract ID, recovery converges without duplicates.
- Never manually advance offsets past unwritten data; prefer replay.

### Late data / watermark

- Late data inside `allowed_lateness` is accepted and upserted.
- Data beyond the watermark is dead-lettered to `md.late`. Inspect it, and if the
  lateness budget was simply too tight, raise `APEX_ALLOWED_LATENESS` /
  `COMPUTE_ALLOWED_LATENESS_US` and replay the affected raw records.

### Batch backfill

`apps/batch-job` writes bronze Parquet with deterministic IDs, so re-running a
backfill is idempotent. Use `--with-analytics` to run the shared operators and
write servable Parquet in the same pass.

## Benchmark operations

- `make bench` runs the `standard` profile, writes
  `benchmarks/results/<utc>-standard.json`, and compares portable ratios,
  fingerprints, and codec compression against `benchmarks/baseline.json`.
- Regression gate tolerance is 50% by default; override with
  `--regression-tolerance` or bypass reporting-only with `--allow-regression`.
- Regenerate the baseline only after an intentional, reviewed performance change:
  `make bench-update`, then commit `benchmarks/baseline.json`.
- For publishable numbers, pin CPU affinity and thread counts, run on an idle
  machine, and compare medians across at least three invocations. Full details
  live in `benchmarks/README.md`.
