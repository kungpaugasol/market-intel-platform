// Package normalize turns raw feed events into canonical MarketEvents:
// canonical entity ids, deterministic event ids, ingest_ts stamping, and
// watermark observation.
package normalize

import (
	"errors"
	"fmt"
	"strings"
	"time"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/contracts/go/marketintel"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/watermark"
)

type Clock func() time.Time

type Result struct {
	Event       *marketintelv1.MarketEvent
	WatermarkUS int64
	Late        bool
}

type Normalizer struct {
	source        string
	schemaVersion string
	clock         Clock
	watermark     *watermark.Watermark
}

func New(source, schemaVersion string, allowedLateness time.Duration) *Normalizer {
	return NewWithClock(source, schemaVersion, allowedLateness, time.Now)
}

func NewWithClock(source, schemaVersion string, allowedLateness time.Duration, clock Clock) *Normalizer {
	if clock == nil {
		clock = time.Now
	}
	return &Normalizer{
		source:        source,
		schemaVersion: schemaVersion,
		clock:         clock,
		watermark:     watermark.New(allowedLateness),
	}
}

func EventTypeName(t marketintelv1.EventType) (string, error) {
	switch t {
	case marketintelv1.EventType_EVENT_TYPE_TRADE:
		return "TRADE", nil
	case marketintelv1.EventType_EVENT_TYPE_QUOTE:
		return "QUOTE", nil
	case marketintelv1.EventType_EVENT_TYPE_BAR:
		return "BAR", nil
	default:
		return "", fmt.Errorf("unsupported event type %s", t.String())
	}
}

func (n *Normalizer) Normalize(event *marketintelv1.MarketEvent) (Result, error) {
	if event == nil {
		return Result{}, errors.New("normalize: nil event")
	}
	entity, err := marketintel.CanonicalEntityID(event.GetEntityId())
	if err != nil {
		return Result{}, fmt.Errorf("normalize: entity_id: %w", err)
	}
	eventType, err := EventTypeName(event.GetEventType())
	if err != nil {
		return Result{}, fmt.Errorf("normalize: %w", err)
	}
	if event.GetEventTsUs() <= 0 {
		return Result{}, errors.New("normalize: event_ts_us must be positive")
	}

	source := strings.TrimSpace(event.GetSource())
	if source == "" {
		source = n.source
	}
	if source == "" {
		return Result{}, errors.New("normalize: source is required")
	}
	event.Source = source
	event.EntityId = entity

	if strings.TrimSpace(event.GetSchemaVersion()) == "" {
		event.SchemaVersion = n.schemaVersion
	}
	if event.GetIngestTsUs() <= 0 {
		event.IngestTsUs = n.clock().UTC().UnixMicro()
	}

	eventID, err := marketintel.EventID(
		source,
		entity,
		eventType,
		event.GetEventTsUs(),
		event.GetSeq(),
	)
	if err != nil {
		return Result{}, fmt.Errorf("normalize: event_id: %w", err)
	}
	event.EventId = eventID

	wm, late := n.watermark.Observe(event.GetEventTsUs())
	return Result{Event: event, WatermarkUS: wm, Late: late}, nil
}
