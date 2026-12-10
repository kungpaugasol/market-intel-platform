package kafka

import (
	"testing"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
)

func TestNewPublisherValidation(t *testing.T) {
	if _, err := NewPublisher(nil, "t"); err == nil {
		t.Fatal("expected error for no brokers")
	}
	if _, err := NewPublisher([]string{"localhost:9092"}, ""); err == nil {
		t.Fatal("expected error for empty topic")
	}
}

func TestNewRecordKeysByEntity(t *testing.T) {
	p := &Publisher{topic: "md.raw"}
	record, err := p.newRecord(&marketintelv1.MarketEvent{EntityId: "AAPL", EventId: "abc"})
	if err != nil {
		t.Fatal(err)
	}
	if string(record.Key) != "AAPL" {
		t.Fatalf("key = %q", record.Key)
	}
	if record.Topic != "md.raw" {
		t.Fatalf("topic = %q", record.Topic)
	}
	headers := map[string]string{}
	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["content-type"] != "application/x-protobuf" || headers["event-id"] != "abc" {
		t.Fatalf("headers = %v", headers)
	}
}

func TestNewRecordRejectsEmptyEntity(t *testing.T) {
	p := &Publisher{topic: "md.raw"}
	if _, err := p.newRecord(&marketintelv1.MarketEvent{}); err == nil {
		t.Fatal("expected error")
	}
}
