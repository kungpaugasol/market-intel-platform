// Package redis keeps the latest event per entity, idempotently.
//
// Updates are ordered by (event_ts_us, seq, event_id): a replay of an older or
// identical event is a no-op, so Kafka at-least-once delivery cannot move the
// "latest" pointer backwards.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/sinks"
	goredis "github.com/redis/go-redis/v9"
)

type Config struct {
	Addr      string
	Password  string
	DB        int
	KeyPrefix string
}

type LatestEvent struct {
	EventID       string
	EntityID      string
	EventType     string
	SchemaVersion string
	Source        string
	EventTSUS     int64
	IngestTSUS    int64
	Seq           int64
	Payload       string
}

// Store persists the latest event for a key. Implementations must be
// idempotent and must never replace a newer event with an older one.
type Store interface {
	Update(ctx context.Context, key string, event LatestEvent) (bool, error)
	Ping(ctx context.Context) error
	Close() error
}

type Writer struct {
	store     Store
	keyPrefix string
}

var _ sinks.BatchEventWriter = (*Writer)(nil)

func NewWriter(cfg Config) (*Writer, error) {
	if cfg.Addr == "" {
		return nil, errors.New("redis: no address configured")
	}
	client := goredis.NewClient(&goredis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	return NewWriterWithStore(NewRedisStore(client), cfg.KeyPrefix), nil
}

func NewWriterWithStore(store Store, keyPrefix string) *Writer {
	if keyPrefix == "" {
		keyPrefix = "market:"
	}
	return &Writer{store: store, keyPrefix: keyPrefix}
}

func (w *Writer) WriteEvent(ctx context.Context, event *marketintelv1.MarketEvent) error {
	entity := event.GetEntityId()
	if entity == "" {
		return errors.New("redis: event has empty entity_id")
	}
	if event.GetEventId() == "" {
		return errors.New("redis: event has empty event_id")
	}
	key := w.keyPrefix + "events:last:" + entity
	payload, err := payloadJSON(event)
	if err != nil {
		return fmt.Errorf("redis: encode payload for %q: %w", entity, err)
	}
	if _, err := w.store.Update(ctx, key, LatestEvent{
		EventID:       event.GetEventId(),
		EntityID:      entity,
		EventType:     event.GetEventType().String(),
		SchemaVersion: event.GetSchemaVersion(),
		Source:        event.GetSource(),
		EventTSUS:     event.GetEventTsUs(),
		IngestTSUS:    event.GetIngestTsUs(),
		Seq:           int64(event.GetSeq()),
		Payload:       payload,
	}); err != nil {
		return fmt.Errorf("redis: write event %q: %w", event.GetEventId(), err)
	}
	return nil
}

func (w *Writer) WriteEvents(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	for _, event := range events {
		if err := w.WriteEvent(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) Ping(ctx context.Context) error { return w.store.Ping(ctx) }
func (w *Writer) Close() error                   { return w.store.Close() }

func payloadJSON(event *marketintelv1.MarketEvent) (string, error) {
	payload := map[string]any{}
	switch p := event.GetPayload().(type) {
	case *marketintelv1.MarketEvent_Trade:
		payload["kind"] = "trade"
		payload["price"] = p.Trade.GetPrice()
		payload["quantity"] = p.Trade.GetQuantity()
		payload["side"] = p.Trade.GetSide().String()
	case *marketintelv1.MarketEvent_Quote:
		payload["kind"] = "quote"
		payload["bid_price"] = p.Quote.GetBidPrice()
		payload["ask_price"] = p.Quote.GetAskPrice()
		payload["bid_quantity"] = p.Quote.GetBidQuantity()
		payload["ask_quantity"] = p.Quote.GetAskQuantity()
	case *marketintelv1.MarketEvent_Bar:
		payload["kind"] = "bar"
		payload["interval"] = p.Bar.GetInterval()
		payload["open"] = p.Bar.GetOpen()
		payload["high"] = p.Bar.GetHigh()
		payload["low"] = p.Bar.GetLow()
		payload["close"] = p.Bar.GetClose()
		payload["volume"] = p.Bar.GetVolume()
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}
