package redis

import (
	"context"
	"errors"
	"testing"

	"github.com/alicebob/miniredis/v2"
	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	goredis "github.com/redis/go-redis/v9"
)

type updateCall struct {
	key   string
	event LatestEvent
}

type fakeStore struct {
	calls  []updateCall
	err    error
	closed bool
}

func (s *fakeStore) Update(_ context.Context, key string, event LatestEvent) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	s.calls = append(s.calls, updateCall{key: key, event: event})
	return true, nil
}
func (s *fakeStore) Ping(context.Context) error { return nil }
func (s *fakeStore) Close() error               { s.closed = true; return nil }

func tradeEvent(entity, id string) *marketintelv1.MarketEvent {
	return &marketintelv1.MarketEvent{
		EventId:       id,
		EntityId:      entity,
		EventType:     marketintelv1.EventType_EVENT_TYPE_TRADE,
		EventTsUs:     100,
		IngestTsUs:    200,
		Seq:           1,
		Source:        "feed-a",
		SchemaVersion: "1.0",
		Payload: &marketintelv1.MarketEvent_Trade{
			Trade: &marketintelv1.Trade{Price: 1.5, Quantity: 2, Side: marketintelv1.EventSide_EVENT_SIDE_BUY},
		},
	}
}

func TestWriterBuildsLatestKey(t *testing.T) {
	store := &fakeStore{}
	w := NewWriterWithStore(store, "market:")
	if err := w.WriteEvent(context.Background(), tradeEvent("AAPL", "e1")); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 {
		t.Fatalf("calls = %d", len(store.calls))
	}
	if store.calls[0].key != "market:events:last:AAPL" {
		t.Fatalf("key = %q", store.calls[0].key)
	}
	if store.calls[0].event.EventID != "e1" || store.calls[0].event.Seq != 1 {
		t.Fatalf("event = %+v", store.calls[0].event)
	}
}

func TestWriterRejectsMissingIDs(t *testing.T) {
	store := &fakeStore{}
	w := NewWriterWithStore(store, "")
	if err := w.WriteEvent(context.Background(), tradeEvent("", "e1")); err == nil {
		t.Fatal("expected empty entity error")
	}
	if err := w.WriteEvent(context.Background(), tradeEvent("AAPL", "")); err == nil {
		t.Fatal("expected empty event id error")
	}
	if len(store.calls) != 0 {
		t.Fatal("invalid events must not hit the store")
	}
}

func TestWriterPropagatesStoreError(t *testing.T) {
	store := &fakeStore{err: errors.New("down")}
	w := NewWriterWithStore(store, "")
	if err := w.WriteEvent(context.Background(), tradeEvent("AAPL", "e1")); err == nil {
		t.Fatal("expected store error")
	}
}

func TestRedisStoreIsIdempotentAndOrdered(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	store := NewRedisStore(client)
	ctx := context.Background()
	key := "market:events:last:AAPL"

	e := LatestEvent{EventID: "a", EntityID: "AAPL", EventTSUS: 100, Seq: 1, IngestTSUS: 10}
	if changed, err := store.Update(ctx, key, e); err != nil || !changed {
		t.Fatalf("first update = %v, %v", changed, err)
	}
	if changed, err := store.Update(ctx, key, e); err != nil || changed {
		t.Fatalf("identical replay = %v, %v", changed, err)
	}

	older := LatestEvent{EventID: "z", EntityID: "AAPL", EventTSUS: 90, Seq: 99, IngestTSUS: 99}
	if changed, err := store.Update(ctx, key, older); err != nil || changed {
		t.Fatalf("older event = %v, %v", changed, err)
	}

	newer := LatestEvent{EventID: "b", EntityID: "AAPL", EventTSUS: 100, Seq: 2, IngestTSUS: 20}
	if changed, err := store.Update(ctx, key, newer); err != nil || !changed {
		t.Fatalf("newer seq = %v, %v", changed, err)
	}

	got := mr.HGet(key, "event_id")
	if got != "b" {
		t.Fatalf("event_id = %q, want b", got)
	}
}
