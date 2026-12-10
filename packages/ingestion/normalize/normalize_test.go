package normalize

import (
	"testing"
	"time"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/contracts/go/marketintel"
)

func fixedClock(t time.Time) Clock { return func() time.Time { return t } }

func event() *marketintelv1.MarketEvent {
	return &marketintelv1.MarketEvent{
		EntityId:      "aapl",
		EntityType:    marketintelv1.EntityType_ENTITY_TYPE_EQUITY,
		EventType:     marketintelv1.EventType_EVENT_TYPE_TRADE,
		EventTsUs:     1_700_000_000_000_000,
		Seq:           7,
		Source:        "feed-a",
		SchemaVersion: "1.0",
		Payload: &marketintelv1.MarketEvent_Trade{
			Trade: &marketintelv1.Trade{Price: 100.5, Quantity: 10, Side: marketintelv1.EventSide_EVENT_SIDE_BUY},
		},
	}
}

func TestAssignsDeterministicEventID(t *testing.T) {
	n := NewWithClock("feed-a", "1.0", time.Second, fixedClock(time.Unix(0, 0)))
	res, err := n.Normalize(event())
	if err != nil {
		t.Fatal(err)
	}
	want, _ := marketintel.EventID("feed-a", "AAPL", "TRADE", 1_700_000_000_000_000, 7)
	if res.Event.GetEventId() != want {
		t.Fatalf("event_id = %q, want %q", res.Event.GetEventId(), want)
	}
	if res.Event.GetEntityId() != "AAPL" {
		t.Fatalf("entity_id = %q", res.Event.GetEntityId())
	}
}

func TestStampsIngestTimestamp(t *testing.T) {
	now := time.Unix(1_700_000_001, 250_000_000)
	n := NewWithClock("feed-a", "1.0", time.Second, fixedClock(now))
	res, err := n.Normalize(event())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := res.Event.GetIngestTsUs(), now.UnixMicro(); got != want {
		t.Fatalf("ingest_ts_us = %d, want %d", got, want)
	}
}

func TestDefaultsSourceAndSchema(t *testing.T) {
	e := event()
	e.Source = ""
	e.SchemaVersion = ""
	n := NewWithClock("default-src", "1.2", time.Second, fixedClock(time.Unix(0, 0)))
	res, err := n.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	if res.Event.GetSource() != "default-src" || res.Event.GetSchemaVersion() != "1.2" {
		t.Fatalf("source/schema = %q/%q", res.Event.GetSource(), res.Event.GetSchemaVersion())
	}
}

func TestWatermarkLate(t *testing.T) {
	n := NewWithClock("feed-a", "1.0", time.Second, fixedClock(time.Unix(0, 0)))
	if _, err := n.Normalize(event()); err != nil {
		t.Fatal(err)
	}
	late := event()
	late.EventTsUs -= 5_000_000 // 5s older, beyond 1s lateness
	res, err := n.Normalize(late)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Late {
		t.Fatal("expected late event")
	}
}

func TestRejectsInvalid(t *testing.T) {
	n := New("feed-a", "1.0", time.Second)
	if _, err := n.Normalize(nil); err == nil {
		t.Fatal("nil event should fail")
	}
	e := event()
	e.EntityId = ""
	if _, err := n.Normalize(e); err == nil {
		t.Fatal("empty entity should fail")
	}
	e = event()
	e.EventType = marketintelv1.EventType_EVENT_TYPE_UNSPECIFIED
	if _, err := n.Normalize(e); err == nil {
		t.Fatal("unspecified event type should fail")
	}
	e = event()
	e.EventTsUs = 0
	if _, err := n.Normalize(e); err == nil {
		t.Fatal("zero timestamp should fail")
	}
}
