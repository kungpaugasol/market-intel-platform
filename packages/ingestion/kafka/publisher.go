// Package kafka provides Kafka producer/consumer implementations for MarketEvents.
package kafka

import (
	"context"
	"errors"
	"fmt"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/publish"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Publisher publishes protobuf-encoded events to a Kafka topic, keyed by entity
// so all events for one entity keep per-entity ordering.
type Publisher struct {
	client *kgo.Client
	topic  string
}

var _ publish.BatchPublisher = (*Publisher)(nil)

func NewPublisher(brokers []string, topic string, opts ...kgo.Opt) (*Publisher, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if topic == "" {
		return nil, errors.New("kafka: no topic configured")
	}

	base := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
	}
	client, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka: create client: %w", err)
	}
	return &Publisher{client: client, topic: topic}, nil
}

func (p *Publisher) Publish(ctx context.Context, event *marketintelv1.MarketEvent) error {
	return p.PublishBatch(ctx, []*marketintelv1.MarketEvent{event})
}

func (p *Publisher) PublishBatch(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	if len(events) == 0 {
		return nil
	}
	records := make([]*kgo.Record, 0, len(events))
	for _, event := range events {
		record, err := p.newRecord(event)
		if err != nil {
			return err
		}
		records = append(records, record)
	}
	return p.client.ProduceSync(ctx, records...).FirstErr()
}

func (p *Publisher) newRecord(event *marketintelv1.MarketEvent) (*kgo.Record, error) {
	if event.GetEntityId() == "" {
		return nil, errors.New("kafka: event has empty entity_id")
	}
	value, err := proto.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("kafka: marshal event: %w", err)
	}
	return &kgo.Record{
		Topic: p.topic,
		Key:   []byte(event.GetEntityId()),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/x-protobuf")},
			{Key: "event-id", Value: []byte(event.GetEventId())},
		},
	}, nil
}

func (p *Publisher) Close() error {
	p.client.Close()
	return nil
}
