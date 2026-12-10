// Command ingest-worker reads a raw feed, normalizes events, and publishes to Kafka.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/config"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/feed"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/kafka"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/logging"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/normalize"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ingest-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	logger := logging.Init(cfg.LogLevel, cfg.LogFormat)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	publisher, err := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		return fmt.Errorf("create kafka publisher: %w", err)
	}

	src, source, err := openFeed(ctx, cfg)
	if err != nil {
		_ = publisher.Close()
		return err
	}

	logger.Info("starting ingestion worker",
		"source", source,
		"topic", cfg.KafkaTopic,
		"brokers", cfg.KafkaBrokers,
		"allowed_lateness", cfg.AllowedLateness,
	)

	normalizer := normalize.New(source, cfg.SchemaVersion, cfg.AllowedLateness)
	w := worker.NewWorker(src, publisher, normalizer,
		worker.WithSource(source),
		worker.WithTopic(cfg.KafkaTopic),
		worker.WithBatchSize(cfg.IngestBatch),
		worker.WithFlushInterval(cfg.IngestFlush),
		worker.WithLogger(logger),
	)
	if err := w.Run(ctx); err != nil {
		return err
	}
	logger.Info("ingestion worker stopped", "source", source)
	return nil
}

// openFeed dials the configured feed, or reads length-delimited protobuf events
// from stdin when no feed address is configured.
func openFeed(ctx context.Context, cfg config.Config) (feed.Feed, string, error) {
	if cfg.FeedAddr == "" {
		return feed.NewReaderFeed(os.Stdin), "stdin", nil
	}
	src, err := feed.DialFeed(ctx, cfg.FeedNetwork, cfg.FeedAddr)
	if err != nil {
		return nil, "", fmt.Errorf("dial feed %s://%s: %w", cfg.FeedNetwork, cfg.FeedAddr, err)
	}
	return src, cfg.FeedNetwork + "://" + cfg.FeedAddr, nil
}
