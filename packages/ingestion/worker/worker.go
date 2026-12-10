// Package worker reads raw events, normalizes them, and publishes batches.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/feed"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/metrics"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/normalize"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/publish"
)

const shutdownFlushTimeout = 5 * time.Second

type Worker struct {
	feed          feed.Feed
	publisher     publish.Publisher
	normalizer    *normalize.Normalizer
	logger        *slog.Logger
	source        string
	topic         string
	batchSize     int
	flushInterval time.Duration
}

type Option func(*Worker)

func WithSource(source string) Option { return func(w *Worker) { w.source = source } }
func WithTopic(topic string) Option   { return func(w *Worker) { w.topic = topic } }
func WithLogger(logger *slog.Logger) Option {
	return func(w *Worker) {
		if logger != nil {
			w.logger = logger
		}
	}
}
func WithFlushInterval(d time.Duration) Option { return func(w *Worker) { w.flushInterval = d } }

func WithBatchSize(size int) Option {
	return func(w *Worker) {
		if size < 1 {
			size = 1
		}
		w.batchSize = size
	}
}

func NewWorker(f feed.Feed, p publish.Publisher, n *normalize.Normalizer, opts ...Option) *Worker {
	w := &Worker{
		feed:          f,
		publisher:     p,
		normalizer:    n,
		logger:        slog.Default(),
		source:        "unknown",
		topic:         "unknown",
		batchSize:     1,
		flushInterval: time.Second,
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Run reads and publishes until the feed is exhausted or ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var closeOnce sync.Once
	closeFeed := func() {
		closeOnce.Do(func() { _ = w.feed.Close() })
	}
	defer closeFeed()
	defer w.closePublisher()

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-runCtx.Done():
			closeFeed()
		case <-done:
		}
	}()

	type result struct {
		event *marketintelv1.MarketEvent
		err   error
	}
	incoming := make(chan result)
	go func() {
		for {
			event, err := w.feed.Next(runCtx)
			select {
			case incoming <- result{event: event, err: err}:
			case <-runCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	batch := make([]*marketintelv1.MarketEvent, 0, w.batchSize)
	flush := func(fctx context.Context) error {
		if len(batch) == 0 {
			return nil
		}
		if err := w.publishBatch(fctx, batch); err != nil {
			if fctx.Err() != nil {
				w.logger.Info("publish cancelled", "source", w.source)
				batch = batch[:0]
				return nil
			}
			metrics.IngestErrorsTotal.WithLabelValues(w.source, "publish").Inc()
			return err
		}
		batch = batch[:0]
		return nil
	}

	var tick <-chan time.Time
	if w.flushInterval > 0 {
		ticker := time.NewTicker(w.flushInterval)
		defer ticker.Stop()
		tick = ticker.C
	}

	for {
		select {
		case <-runCtx.Done():
			shutdownCtx, shutdownCancel := context.WithTimeout(
				context.WithoutCancel(ctx), shutdownFlushTimeout)
			err := flush(shutdownCtx)
			shutdownCancel()
			if err != nil {
				return err
			}
			w.logger.Info("feed read cancelled", "source", w.source)
			return nil

		case <-tick:
			if err := flush(runCtx); err != nil {
				return err
			}

		case res := <-incoming:
			if res.err != nil {
				if flushErr := flush(runCtx); flushErr != nil {
					return flushErr
				}
				if errors.Is(res.err, io.EOF) {
					w.logger.Info("feed exhausted", "source", w.source)
					return nil
				}
				if runCtx.Err() != nil {
					w.logger.Info("feed read cancelled", "source", w.source)
					return nil
				}
				metrics.IngestErrorsTotal.WithLabelValues(w.source, "read").Inc()
				return fmt.Errorf("read feed: %w", res.err)
			}

			metrics.IngestReadTotal.WithLabelValues(w.source).Inc()
			normalized, err := w.normalizer.Normalize(res.event)
			if err != nil {
				metrics.IngestErrorsTotal.WithLabelValues(w.source, "normalize").Inc()
				w.logger.Warn("dropping invalid event", "source", w.source, "err", err)
				continue
			}
			if normalized.Late {
				metrics.IngestLateTotal.WithLabelValues(w.source).Inc()
				w.logger.Debug("late event", "source", w.source,
					"event_id", normalized.Event.GetEventId(),
					"watermark_us", normalized.WatermarkUS,
				)
			}
			batch = append(batch, normalized.Event)
			if len(batch) >= w.batchSize {
				if err := flush(runCtx); err != nil {
					return err
				}
			}
		}
	}
}

func (w *Worker) publishBatch(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	if publisher, ok := w.publisher.(publish.BatchPublisher); ok {
		if err := publisher.PublishBatch(ctx, events); err != nil {
			return fmt.Errorf("publish %d events: %w", len(events), err)
		}
	} else {
		for _, event := range events {
			if err := w.publisher.Publish(ctx, event); err != nil {
				return fmt.Errorf("publish event %q: %w", event.GetEventId(), err)
			}
		}
	}
	for _, event := range events {
		metrics.IngestPublishedTotal.WithLabelValues(w.source, w.topic).Inc()
		w.logger.Debug("published event", "entity_id", event.GetEntityId(), "source", w.source)
	}
	return nil
}

func (w *Worker) closePublisher() {
	if err := w.publisher.Close(); err != nil {
		w.logger.Error("closing publisher", "err", err, "source", w.source)
	}
}
