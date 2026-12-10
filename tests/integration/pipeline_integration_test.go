//go:build integration

package integration

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/contracts/go/marketintel"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/feed"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/normalize"
	misredis "github.com/kungpaugasol/market-intel-platform/packages/ingestion/redis"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/worker"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protodelim"
)

const baseTS = int64(1_700_000_000_000_000)

type capturePublisher struct {
	events []*marketintelv1.MarketEvent
	closed bool
}

func (p *capturePublisher) Publish(_ context.Context, e *marketintelv1.MarketEvent) error {
	p.events = append(p.events, e)
	return nil
}

func (p *capturePublisher) PublishBatch(_ context.Context, events []*marketintelv1.MarketEvent) error {
	p.events = append(p.events, events...)
	return nil
}

func (p *capturePublisher) Close() error { p.closed = true; return nil }

func makeEvent(entity string, seq uint64, ts int64) *marketintelv1.MarketEvent {
	return &marketintelv1.MarketEvent{
		EntityId:   entity,
		EntityType: marketintelv1.EntityType_ENTITY_TYPE_EQUITY,
		EventType:  marketintelv1.EventType_EVENT_TYPE_TRADE,
		EventTsUs:  ts,
		Seq:        seq,
		Source:     "feed-a",
		Payload: &marketintelv1.MarketEvent_Trade{
			Trade: &marketintelv1.Trade{Price: 100.5, Quantity: 3, Side: marketintelv1.EventSide_EVENT_SIDE_BUY},
		},
	}
}

func fixedClock() normalize.Clock {
	return func() time.Time { return time.Unix(1_700_000_001, 0) }
}

func TestFeedWorkerNormalizePipeline(t *testing.T) {
	raw := []*marketintelv1.MarketEvent{
		makeEvent("aapl", 0, baseTS),
		makeEvent("aapl", 1, baseTS+1_000),
		makeEvent("msft", 0, baseTS+2_000),
	}

	buf := &bytes.Buffer{}
	for _, event := range raw {
		if _, err := protodelim.MarshalTo(buf, event); err != nil {
			t.Fatalf("marshal: %v", err)
		}
	}

	publisher := &capturePublisher{}
	normalizer := normalize.NewWithClock("feed-a", "1.0", time.Second, fixedClock())
	w := worker.NewWorker(feed.NewReaderFeed(buf), publisher, normalizer,
		worker.WithBatchSize(2),
		worker.WithFlushInterval(0),
		worker.WithSource("integration"),
		worker.WithTopic("md.raw"),
	)
	if err := w.Run(context.Background()); err != nil {
		t.Fatalf("worker: %v", err)
	}
	if len(publisher.events) != len(raw) {
		t.Fatalf("published %d events, want %d", len(publisher.events), len(raw))
	}
	for i, event := range publisher.events {
		want, err := marketintel.EventID(
			"feed-a", "AAPL", "TRADE", raw[i].GetEventTsUs(), raw[i].GetSeq(),
		)
		if raw[i].GetEntityId() == "msft" {
			want, err = marketintel.EventID(
				"feed-a", "MSFT", "TRADE", raw[i].GetEventTsUs(), raw[i].GetSeq(),
			)
		}
		if err != nil {
			t.Fatal(err)
		}
		if event.GetEventId() != want {
			t.Fatalf("event %d id = %q, want %q", i, event.GetEventId(), want)
		}
		if event.GetIngestTsUs() <= 0 {
			t.Fatalf("event %d missing ingest_ts_us", i)
		}
	}
	if !publisher.closed {
		t.Fatal("publisher not closed")
	}
}

func TestWatermarkAndRedisIdempotency(t *testing.T) {
	normalizer := normalize.NewWithClock("feed-a", "1.0", time.Second, fixedClock())

	first, err := normalizer.Normalize(makeEvent("AAPL", 0, baseTS))
	if err != nil {
		t.Fatal(err)
	}
	if first.Late {
		t.Fatal("first event should not be late")
	}
	lateResult, err := normalizer.Normalize(makeEvent("AAPL", 0, baseTS-5_000_000))
	if err != nil {
		t.Fatal(err)
	}
	if !lateResult.Late {
		t.Fatal("expected event below the watermark to be classified late")
	}

	mr := miniredis.RunT(t)
	store := misredis.NewRedisStore(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}))
	ctx := context.Background()
	key := "market:events:last:AAPL"
	entry := misredis.LatestEvent{
		EventID: first.Event.GetEventId(), EntityID: "AAPL", EventTSUS: baseTS, Seq: 0,
	}
	if changed, err := store.Update(ctx, key, entry); err != nil || !changed {
		t.Fatalf("first redis update = %v, %v", changed, err)
	}
	if changed, err := store.Update(ctx, key, entry); err != nil || changed {
		t.Fatalf("replayed redis update = %v, %v", changed, err)
	}
}
