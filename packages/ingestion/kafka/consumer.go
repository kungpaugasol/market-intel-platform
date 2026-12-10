package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/metrics"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/sinks"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

type Config struct {
	Brokers []string
	Topic   string
	Group   string
}

// Consumer polls records and dispatches decoded events to every writer
// concurrently. Offsets are committed only after all writers succeed.
type Consumer struct {
	cfg     Config
	client  *kgo.Client
	writers []sinks.EventWriter
	logger  *slog.Logger
}

type Option func(*Consumer)

func WithWriter(writer sinks.EventWriter) Option {
	return func(c *Consumer) {
		if writer != nil {
			c.writers = append(c.writers, writer)
		}
	}
}

func WithLogger(logger *slog.Logger) Option {
	return func(c *Consumer) {
		if logger != nil {
			c.logger = logger
		}
	}
}

func NewConsumer(cfg Config, writers []sinks.EventWriter, opts ...Option) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if cfg.Topic == "" {
		return nil, errors.New("kafka: no topic configured")
	}
	if cfg.Group == "" {
		return nil, errors.New("kafka: no consumer group configured")
	}

	c := &Consumer{cfg: cfg, logger: slog.Default()}
	for _, writer := range writers {
		if writer != nil {
			c.writers = append(c.writers, writer)
		}
	}
	for _, opt := range opts {
		opt(c)
	}
	if len(c.writers) == 0 {
		return nil, errors.New("kafka: no writers configured")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: create consumer: %w", err)
	}
	c.client = client
	return c, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.Close()

	for {
		fetches := c.client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil
		}
		if err := c.handleFetchErrors(fetches.Errors()); err != nil {
			return err
		}

		records := fetches.Records()
		if len(records) == 0 {
			continue
		}

		events, processed := c.collect(records)
		if err := c.dispatch(ctx, events); err != nil {
			metrics.ConsumerErrorsTotal.WithLabelValues("write").Inc()
			return err
		}
		if err := c.client.CommitRecords(ctx, processed...); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			metrics.ConsumerErrorsTotal.WithLabelValues("commit").Inc()
			return fmt.Errorf("kafka: commit offsets: %w", err)
		}
		metrics.ConsumerCommittedTotal.WithLabelValues(c.cfg.Group).Add(float64(len(processed)))
	}
}

func (c *Consumer) handleFetchErrors(fetchErrors []kgo.FetchError) error {
	for _, fetchErr := range fetchErrors {
		if errors.Is(fetchErr.Err, context.Canceled) {
			continue
		}
		metrics.ConsumerErrorsTotal.WithLabelValues("fetch").Inc()
		c.logger.Error("kafka fetch error",
			"topic", fetchErr.Topic,
			"partition", fetchErr.Partition,
			"err", fetchErr.Err,
		)
		return fmt.Errorf("kafka: fetch: %w", fetchErr.Err)
	}
	return nil
}

// collect decodes records into events. Every record is returned as processed,
// including poison pills, so their offsets can still be committed.
func (c *Consumer) collect(records []*kgo.Record) ([]*marketintelv1.MarketEvent, []*kgo.Record) {
	events := make([]*marketintelv1.MarketEvent, 0, len(records))
	processed := make([]*kgo.Record, 0, len(records))

	for _, record := range records {
		metrics.ConsumerRecordsTotal.WithLabelValues(record.Topic).Inc()

		event := &marketintelv1.MarketEvent{}
		if err := proto.Unmarshal(record.Value, event); err != nil {
			metrics.ConsumerErrorsTotal.WithLabelValues("decode").Inc()
			c.logger.Warn("dropping undecodable record",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"err", err,
			)
			processed = append(processed, record)
			continue
		}
		events = append(events, event)
		processed = append(processed, record)
	}
	return events, processed
}

func (c *Consumer) dispatch(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	if len(events) == 0 {
		return nil
	}

	var wg sync.WaitGroup
	errs := make([]error, len(c.writers))
	for i, writer := range c.writers {
		wg.Add(1)
		go func(i int, writer sinks.EventWriter) {
			defer wg.Done()
			errs[i] = c.write(ctx, writer, events)
		}(i, writer)
	}
	wg.Wait()

	return errors.Join(errs...)
}

func (c *Consumer) write(ctx context.Context, writer sinks.EventWriter, events []*marketintelv1.MarketEvent) error {
	if batchWriter, ok := writer.(sinks.BatchEventWriter); ok {
		if err := batchWriter.WriteEvents(ctx, events); err != nil {
			return fmt.Errorf("kafka: write batch to %T: %w", writer, err)
		}
		return nil
	}
	for _, event := range events {
		if err := writer.WriteEvent(ctx, event); err != nil {
			return fmt.Errorf("kafka: write event %q to %T: %w", event.GetEventId(), writer, err)
		}
	}
	return nil
}
