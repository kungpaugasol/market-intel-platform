package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/sinks"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

func TestNewConsumerValidation(t *testing.T) {
	writer := &fakeWriter{}
	if _, err := NewConsumer(Config{Brokers: nil, Topic: "t", Group: "g"}, []sinks.EventWriter{writer}); err == nil {
		t.Fatal("expected validation error for no brokers")
	}
	if _, err := NewConsumer(Config{Brokers: []string{"b:9092"}, Topic: "t", Group: "g"}, nil); err == nil {
		t.Fatal("expected validation error for no writers")
	}
}

type fakeWriter struct {
	events []*marketintelv1.MarketEvent
	err    error
	closed bool
}

func (w *fakeWriter) WriteEvent(_ context.Context, event *marketintelv1.MarketEvent) error {
	if w.err != nil {
		return w.err
	}
	w.events = append(w.events, event)
	return nil
}

func (w *fakeWriter) WriteEvents(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	for _, e := range events {
		if err := w.WriteEvent(ctx, e); err != nil {
			return err
		}
	}
	return nil
}

func (w *fakeWriter) Close() error { w.closed = true; return nil }

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestCollectSkipsPoisonPills(t *testing.T) {
	c := &Consumer{logger: discardLogger()}
	good, _ := proto.Marshal(&marketintelv1.MarketEvent{EventId: "abc"})
	records := []*kgo.Record{
		{Topic: "md.raw", Value: good},
		{Topic: "md.raw", Value: []byte("not-protobuf")},
	}
	events, processed := c.collect(records)
	if len(events) != 1 || events[0].GetEventId() != "abc" {
		t.Fatalf("events = %v", events)
	}
	if len(processed) != 2 {
		t.Fatalf("processed = %d, want 2", len(processed))
	}
}

func TestDispatchJoinsWriterErrors(t *testing.T) {
	c := &Consumer{
		logger:  discardLogger(),
		writers: []sinks.EventWriter{&fakeWriter{}, &fakeWriter{err: errors.New("ch down")}},
	}
	err := c.dispatch(context.Background(), []*marketintelv1.MarketEvent{{EventId: "abc"}})
	if err == nil {
		t.Fatal("expected joined error")
	}
}

func TestWriteFallsBackToSingleEvents(t *testing.T) {
	single := &singleOnlyWriter{}
	c := &Consumer{writers: []sinks.EventWriter{single}}
	events := []*marketintelv1.MarketEvent{{EventId: "a"}, {EventId: "b"}}
	if err := c.write(context.Background(), single, events); err != nil {
		t.Fatal(err)
	}
	if len(single.events) != 2 {
		t.Fatalf("events = %d", len(single.events))
	}
}

type singleOnlyWriter struct{ events []*marketintelv1.MarketEvent }

func (w *singleOnlyWriter) WriteEvent(_ context.Context, e *marketintelv1.MarketEvent) error {
	w.events = append(w.events, e)
	return nil
}
func (w *singleOnlyWriter) Close() error { return nil }
