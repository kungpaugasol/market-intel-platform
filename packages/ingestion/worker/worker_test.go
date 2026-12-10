package worker

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/normalize"
)

type sliceFeed struct {
	events []*marketintelv1.MarketEvent
	err    error
	i      int
	closed bool
}

func (f *sliceFeed) Next(context.Context) (*marketintelv1.MarketEvent, error) {
	if f.i < len(f.events) {
		e := f.events[f.i]
		f.i++
		return e, nil
	}
	if f.err != nil {
		return nil, f.err
	}
	return nil, io.EOF
}

func (f *sliceFeed) Close() error { f.closed = true; return nil }

type capturePublisher struct {
	batches [][]*marketintelv1.MarketEvent
	singles int
	closed  bool
	err     error
}

func (p *capturePublisher) Publish(_ context.Context, event *marketintelv1.MarketEvent) error {
	if p.err != nil {
		return p.err
	}
	p.singles++
	p.batches = append(p.batches, []*marketintelv1.MarketEvent{event})
	return nil
}

func (p *capturePublisher) PublishBatch(_ context.Context, events []*marketintelv1.MarketEvent) error {
	if p.err != nil {
		return p.err
	}
	cp := make([]*marketintelv1.MarketEvent, len(events))
	copy(cp, events)
	p.batches = append(p.batches, cp)
	return nil
}

func (p *capturePublisher) Close() error { p.closed = true; return nil }

func event(entity string, seq uint64) *marketintelv1.MarketEvent {
	return &marketintelv1.MarketEvent{
		EntityId:   entity,
		EntityType: marketintelv1.EntityType_ENTITY_TYPE_EQUITY,
		EventType:  marketintelv1.EventType_EVENT_TYPE_TRADE,
		EventTsUs:  1_700_000_000_000_000 + int64(seq),
		Seq:        seq,
		Source:     "feed-a",
		Payload: &marketintelv1.MarketEvent_Trade{
			Trade: &marketintelv1.Trade{Price: 1, Quantity: 1},
		},
	}
}

func normalizer() *normalize.Normalizer {
	clock := func() time.Time { return time.Unix(1_700_000_001, 0) }
	return normalize.NewWithClock("feed-a", "1.0", time.Second, clock)
}

func TestRunPublishesNormalizedBatches(t *testing.T) {
	f := &sliceFeed{events: []*marketintelv1.MarketEvent{event("aapl", 0), event("msft", 0), event("aapl", 1)}}
	p := &capturePublisher{}
	w := NewWorker(f, p, normalizer(),
		WithBatchSize(2),
		WithFlushInterval(0),
		WithSource("test"),
		WithTopic("md.raw"),
	)
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(p.batches) != 2 || len(p.batches[0]) != 2 || len(p.batches[1]) != 1 {
		t.Fatalf("batches = %v", p.batches)
	}
	for _, batch := range p.batches {
		for _, e := range batch {
			if e.GetEventId() == "" {
				t.Fatal("event_id not assigned")
			}
			if e.GetIngestTsUs() <= 0 {
				t.Fatal("ingest_ts_us not stamped")
			}
		}
	}
	if !p.closed || !f.closed {
		t.Fatal("feed and publisher must be closed")
	}
}

func TestRunSkipsInvalidEvents(t *testing.T) {
	bad := event("", 0) // missing entity
	f := &sliceFeed{events: []*marketintelv1.MarketEvent{bad, event("AAPL", 0)}}
	p := &capturePublisher{}
	w := NewWorker(f, p, normalizer(), WithBatchSize(10), WithFlushInterval(0))
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(p.batches) != 1 || len(p.batches[0]) != 1 {
		t.Fatalf("expected one valid event, got %v", p.batches)
	}
}

func TestRunPropagatesReadError(t *testing.T) {
	sentinel := errors.New("boom")
	f := &sliceFeed{events: []*marketintelv1.MarketEvent{event("AAPL", 0)}, err: sentinel}
	p := &capturePublisher{}
	w := NewWorker(f, p, normalizer(), WithBatchSize(1), WithFlushInterval(0))
	err := w.Run(context.Background())
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want wrapped sentinel", err)
	}
}

func TestRunFlushesPartialBatchOnEOF(t *testing.T) {
	f := &sliceFeed{events: []*marketintelv1.MarketEvent{event("AAPL", 0)}}
	p := &capturePublisher{}
	w := NewWorker(f, p, normalizer(), WithBatchSize(10), WithFlushInterval(0))
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(p.batches) != 1 || len(p.batches[0]) != 1 {
		t.Fatalf("batches = %v", p.batches)
	}
}
