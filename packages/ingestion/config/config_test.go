package config

import (
	"reflect"
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"APEX_HOST", "APEX_PORT", "APEX_KAFKA_BROKERS", "APEX_KAFKA_TOPIC",
		"APEX_KAFKA_GROUP", "APEX_FEED_NETWORK", "APEX_FEED_ADDR",
		"APEX_INGEST_BATCH_SIZE", "APEX_INGEST_FLUSH_INTERVAL",
		"APEX_ALLOWED_LATENESS", "APEX_SCHEMA_VERSION", "APEX_READY_TIMEOUT",
		"APEX_READY_CHECK_STORES", "APEX_REDIS_ADDR", "APEX_REDIS_PASSWORD",
		"APEX_REDIS_DB", "APEX_REDIS_KEY_PREFIX", "APEX_CLICKHOUSE_DSN",
		"APEX_CLICKHOUSE_TABLE", "APEX_CLICKHOUSE_MAX_OPEN_CONNS",
		"APEX_CLICKHOUSE_MAX_IDLE_CONNS", "APEX_CLICKHOUSE_CONN_MAX_LIFETIME",
		"APEX_CLICKHOUSE_DIAL_TIMEOUT",
	} {
		t.Setenv(key, "")
	}
}

func TestDefaults(t *testing.T) {
	clearEnv(t)
	cfg := Load()
	if got, want := cfg.Addr(), "0.0.0.0:8080"; got != want {
		t.Fatalf("Addr = %q, want %q", got, want)
	}
	if got, want := cfg.KafkaBrokers, []string{"localhost:9092"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("KafkaBrokers = %v, want %v", got, want)
	}
	if got, want := cfg.KafkaTopic, "md.raw"; got != want {
		t.Fatalf("KafkaTopic = %q, want %q", got, want)
	}
	if got, want := cfg.AllowedLateness, time.Second; got != want {
		t.Fatalf("AllowedLateness = %v, want %v", got, want)
	}
	if got, want := cfg.SchemaVersion, "1.0"; got != want {
		t.Fatalf("SchemaVersion = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseTable, "market_events"; got != want {
		t.Fatalf("ClickHouseTable = %q, want %q", got, want)
	}
}

func TestOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("APEX_KAFKA_BROKERS", "a:9092, b:9092")
	t.Setenv("APEX_INGEST_BATCH_SIZE", "50")
	t.Setenv("APEX_INGEST_FLUSH_INTERVAL", "250ms")
	t.Setenv("APEX_ALLOWED_LATENESS", "5s")
	t.Setenv("APEX_READY_CHECK_STORES", "true")
	t.Setenv("APEX_CLICKHOUSE_TABLE", "apex.events")

	cfg := Load()
	if got, want := cfg.KafkaBrokers, []string{"a:9092", "b:9092"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("KafkaBrokers = %v, want %v", got, want)
	}
	if cfg.IngestBatch != 50 {
		t.Fatalf("IngestBatch = %d, want 50", cfg.IngestBatch)
	}
	if cfg.IngestFlush != 250*time.Millisecond {
		t.Fatalf("IngestFlush = %v, want 250ms", cfg.IngestFlush)
	}
	if cfg.AllowedLateness != 5*time.Second {
		t.Fatalf("AllowedLateness = %v, want 5s", cfg.AllowedLateness)
	}
	if !cfg.ReadyCheckStores {
		t.Fatal("ReadyCheckStores = false, want true")
	}
	if cfg.ClickHouseTable != "apex.events" {
		t.Fatalf("ClickHouseTable = %q", cfg.ClickHouseTable)
	}
}
