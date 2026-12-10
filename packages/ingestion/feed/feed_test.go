package feed

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"google.golang.org/protobuf/encoding/protodelim"
)

func encodeEvents(t *testing.T, events ...*marketintelv1.MarketEvent) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	for _, event := range events {
		if _, err := protodelim.MarshalTo(buf, event); err != nil {
			t.Fatalf("marshal: %v", err)
		}
	}
	return buf
}

func TestReaderFeedReadsUntilEOF(t *testing.T) {
	buf := encodeEvents(t,
		&marketintelv1.MarketEvent{EntityId: "AAPL"},
		&marketintelv1.MarketEvent{EntityId: "MSFT"},
	)
	f := NewReaderFeed(buf)
	ctx := context.Background()

	first, err := f.Next(ctx)
	if err != nil || first.GetEntityId() != "AAPL" {
		t.Fatalf("first = %v, %v", first.GetEntityId(), err)
	}
	second, err := f.Next(ctx)
	if err != nil || second.GetEntityId() != "MSFT" {
		t.Fatalf("second = %v, %v", second.GetEntityId(), err)
	}
	if _, err := f.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestReaderFeedHonoursContext(t *testing.T) {
	f := NewReaderFeed(bytes.NewReader(nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestMultiFeedMergesAndEnds(t *testing.T) {
	a := NewReaderFeed(encodeEvents(t, &marketintelv1.MarketEvent{EntityId: "A"}))
	b := NewReaderFeed(encodeEvents(t, &marketintelv1.MarketEvent{EntityId: "B"}))
	m := NewMultiFeed(a, b)

	seen := map[string]bool{}
	for {
		event, err := m.Next(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		seen[event.GetEntityId()] = true
	}
	if !seen["A"] || !seen["B"] {
		t.Fatalf("missing events: %v", seen)
	}
}
