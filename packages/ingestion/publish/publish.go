// Package publish defines the ingest worker's downstream publisher interface.
package publish

import (
	"context"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
)

// Publisher delivers events to a downstream sink, such as a Kafka topic.
type Publisher interface {
	Publish(ctx context.Context, event *marketintelv1.MarketEvent) error
	Close() error
}

// BatchPublisher is a Publisher that can deliver several events in one call.
type BatchPublisher interface {
	Publisher
	PublishBatch(ctx context.Context, events []*marketintelv1.MarketEvent) error
}
