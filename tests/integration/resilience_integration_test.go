//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/alicebob/miniredis/v2"
	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/contracts/go/marketintel"
	misredis "github.com/kungpaugasol/market-intel-platform/packages/ingestion/redis"
	goredis "github.com/redis/go-redis/v9"
)

func eventWithID(entity string, seq uint64, ts int64) *marketintelv1.MarketEvent {
	event := makeEvent(entity, seq, ts)
	id, err := marketintel.EventID("feed-a", entity, "TRADE", ts, seq)
	if err != nil {
		panic(err)
	}
	event.EventId = id
	return event
}

// flakyStore wraps a real Redis store and fails the next Update once, simulating
// a downstream outage that recovers on retry.
type flakyStore struct {
	inner    misredis.Store
	failNext bool
}

func (s *flakyStore) Update(ctx context.Context, key string, event misredis.LatestEvent) (bool, error) {
	if s.failNext {
		s.failNext = false
		return false, errors.New("redis temporarily unavailable")
	}
	return s.inner.Update(ctx, key, event)
}

func (s *flakyStore) Ping(ctx context.Context) error { return s.inner.Ping(ctx) }
func (s *flakyStore) Close() error                   { return s.inner.Close() }

func TestRedisSinkFailureSurfacesThenRetryIsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	store := &flakyStore{inner: misredis.NewRedisStore(client), failNext: true}
	writer := misredis.NewWriterWithStore(store, "market:")
	ctx := context.Background()
	event := eventWithID("AAPL", 0, baseTS)
	key := "market:events:last:AAPL"

	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{event}); err == nil {
		t.Fatal("expected downstream failure to surface")
	}
	if got := mr.HGet(key, "event_id"); got != "" {
		t.Fatalf("failed write must not reach redis, got %q", got)
	}

	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{event}); err != nil {
		t.Fatalf("retry after recovery: %v", err)
	}
	if got := mr.HGet(key, "event_id"); got != event.GetEventId() {
		t.Fatalf("event_id = %q, want %q", got, event.GetEventId())
	}

	// Replaying the same batch is a no-op and leaves the pointer in place.
	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{event}); err != nil {
		t.Fatalf("duplicate replay: %v", err)
	}
	if got := mr.HGet(key, "event_id"); got != event.GetEventId() {
		t.Fatalf("duplicate replay moved pointer to %q", got)
	}
}

func TestRedisSinkKeepsNewestUnderDuplicateAndOutOfOrderDelivery(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	writer := misredis.NewWriterWithStore(misredis.NewRedisStore(client), "market:")
	ctx := context.Background()
	newer := eventWithID("AAPL", 2, baseTS+2_000)
	older := eventWithID("AAPL", 0, baseTS)
	key := "market:events:last:AAPL"

	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{newer}); err != nil {
		t.Fatalf("write newer: %v", err)
	}
	// At-least-once redelivery of an older record must not move the pointer back.
	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{older}); err != nil {
		t.Fatalf("write older: %v", err)
	}
	if err := writer.WriteEvents(ctx, []*marketintelv1.MarketEvent{newer}); err != nil {
		t.Fatalf("replay newer: %v", err)
	}
	if got := mr.HGet(key, "event_id"); got != newer.GetEventId() {
		t.Fatalf("event_id = %q, want newest %q", got, newer.GetEventId())
	}
	if got := mr.HGet(key, "seq"); got != "2" {
		t.Fatalf("seq = %q, want 2", got)
	}
}
