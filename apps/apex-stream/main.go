// Command apex-stream is the serving edge: /health, /ready, and /metrics.
package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/clickhouse"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/config"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/logging"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/ready"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/redis"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "apex-stream:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	logger := logging.Init(cfg.LogLevel, cfg.LogFormat)

	registry := ready.New()
	if cfg.ReadyCheckStores {
		if err := addStoreChecks(cfg, registry, logger); err != nil {
			return err
		}
	}
	registry.SetReady(true)

	logger.Info("starting apex-stream", "host", cfg.Host, "port", cfg.Port)
	return server.Serve(cfg, registry, logger)
}

func addStoreChecks(cfg config.Config, registry *ready.Registry, logger *slog.Logger) error {
	redisWriter, err := redis.NewWriter(redis.Config{
		Addr:      cfg.RedisAddr,
		Password:  cfg.RedisPassword,
		DB:        cfg.RedisDB,
		KeyPrefix: cfg.RedisKeyPrefix,
	})
	if err != nil {
		return fmt.Errorf("ready: redis: %w", err)
	}
	registry.AddCheck("redis", redisWriter.Ping)

	clickhouseWriter, err := clickhouse.NewWriter(clickhouse.Config{
		DSN:             cfg.ClickHouseDSN,
		Table:           cfg.ClickHouseTable,
		MaxOpenConns:    cfg.ClickHouseMaxOpenConns,
		MaxIdleConns:    cfg.ClickHouseMaxIdleConns,
		ConnMaxLifetime: cfg.ClickHouseConnMaxLifetime,
		DialTimeout:     cfg.ClickHouseDialTimeout,
	})
	if err != nil {
		return fmt.Errorf("ready: clickhouse: %w", err)
	}
	registry.AddCheck("clickhouse", clickhouseWriter.Ping)

	logger.Info("readiness checks enabled", "stores", []string{"redis", "clickhouse"})
	return nil
}
