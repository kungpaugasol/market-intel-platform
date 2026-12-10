// Package sinks defines downstream writer interfaces fed by the Kafka consumer.
package sinks

import (
	"context"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
)

// EventWriter persists market events to one sink. Writes must be idempotent on
// event_id so Kafka replays cannot create duplicates.
type EventWriter interface {
	WriteEvent(ctx context.Context, event *marketintelv1.MarketEvent) error
	Close() error
}

// BatchEventWriter is an EventWriter that can persist several events at once.
type BatchEventWriter interface {
	EventWriter
	WriteEvents(ctx context.Context, events []*marketintelv1.MarketEvent) error
}
