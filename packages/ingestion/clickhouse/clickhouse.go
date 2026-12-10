// Package clickhouse persists market events into an idempotent ReplacingMergeTree.
package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/sinks"
)

const defaultTable = "market_events"

const schema = "(" +
	"event_id String, " +
	"entity_id LowCardinality(String), " +
	"entity_type LowCardinality(String), " +
	"event_type LowCardinality(String), " +
	"event_ts_us Int64, " +
	"ingest_ts_us Int64, " +
	"seq UInt64, " +
	"source LowCardinality(String), " +
	"schema_version LowCardinality(String), " +
	"price Float64, " +
	"quantity Int64, " +
	"side LowCardinality(String), " +
	"bid_price Float64, " +
	"ask_price Float64, " +
	"bar_open Float64, " +
	"bar_high Float64, " +
	"bar_low Float64, " +
	"bar_close Float64, " +
	"bar_volume Float64" +
	") ENGINE = ReplacingMergeTree(ingest_ts_us) ORDER BY event_id"

const insertColumns = "(event_id, entity_id, entity_type, event_type, event_ts_us, " +
	"ingest_ts_us, seq, source, schema_version, price, quantity, side, bid_price, " +
	"ask_price, bar_open, bar_high, bar_low, bar_close, bar_volume)"

var tablePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// Conn and Batch are the minimal driver surface the writer needs, so tests can
// substitute fakes without a live server.
type Conn interface {
	Exec(ctx context.Context, query string, args ...any) error
	PrepareBatch(ctx context.Context, query string) (Batch, error)
	Ping(ctx context.Context) error
	Close() error
}

type Batch interface {
	Append(v ...any) error
	Send() error
	Abort() error
	Close() error
}

type driverConn struct{ conn driver.Conn }

func (d driverConn) Exec(ctx context.Context, query string, args ...any) error {
	return d.conn.Exec(ctx, query, args...)
}

func (d driverConn) PrepareBatch(ctx context.Context, query string) (Batch, error) {
	return d.conn.PrepareBatch(ctx, query)
}

func (d driverConn) Ping(ctx context.Context) error { return d.conn.Ping(ctx) }
func (d driverConn) Close() error                   { return d.conn.Close() }

type Config struct {
	DSN   string
	Table string

	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	DialTimeout     time.Duration
}

type Writer struct {
	conn  Conn
	table string
}

var _ sinks.BatchEventWriter = (*Writer)(nil)

func NewWriter(cfg Config) (*Writer, error) {
	if cfg.DSN == "" {
		return nil, errors.New("clickhouse: no DSN configured")
	}
	table := cfg.Table
	if table == "" {
		table = defaultTable
	}
	if !tablePattern.MatchString(table) {
		return nil, fmt.Errorf("clickhouse: invalid table %q", table)
	}

	opts, err := ch.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: parse DSN: %w", err)
	}
	applyPoolOptions(opts, cfg)
	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open: %w", err)
	}
	return NewWriterWithConn(driverConn{conn}, table), nil
}

func applyPoolOptions(opts *ch.Options, cfg Config) {
	if cfg.MaxOpenConns > 0 {
		opts.MaxOpenConns = cfg.MaxOpenConns
	}
	if cfg.MaxIdleConns > 0 {
		opts.MaxIdleConns = cfg.MaxIdleConns
	}
	if cfg.ConnMaxLifetime > 0 {
		opts.ConnMaxLifetime = cfg.ConnMaxLifetime
	}
	if cfg.DialTimeout > 0 {
		opts.DialTimeout = cfg.DialTimeout
	}
}

func NewWriterWithConn(conn Conn, table string) *Writer {
	if table == "" {
		table = defaultTable
	}
	return &Writer{conn: conn, table: table}
}

func (w *Writer) EnsureSchema(ctx context.Context) error {
	query := "CREATE TABLE IF NOT EXISTS " + w.table + " " + schema
	if err := w.conn.Exec(ctx, query); err != nil {
		return fmt.Errorf("clickhouse: ensure schema: %w", err)
	}
	return nil
}

func (w *Writer) WriteEvents(ctx context.Context, events []*marketintelv1.MarketEvent) error {
	if len(events) == 0 {
		return nil
	}
	for _, event := range events {
		if event.GetEventId() == "" {
			return errors.New("clickhouse: event has empty event_id")
		}
		if event.GetEntityId() == "" {
			return errors.New("clickhouse: event has empty entity_id")
		}
	}

	batch, err := w.conn.PrepareBatch(ctx, "INSERT INTO "+w.table+" "+insertColumns)
	if err != nil {
		return fmt.Errorf("clickhouse: prepare batch: %w", err)
	}
	defer batch.Close()

	for _, event := range events {
		if err := batch.Append(eventValues(event)...); err != nil {
			_ = batch.Abort()
			return fmt.Errorf("clickhouse: append event %q: %w", event.GetEventId(), err)
		}
	}

	if err := batch.Send(); err != nil {
		_ = batch.Abort()
		return fmt.Errorf("clickhouse: send batch of %d events: %w", len(events), err)
	}
	return nil
}

func (w *Writer) WriteEvent(ctx context.Context, event *marketintelv1.MarketEvent) error {
	return w.WriteEvents(ctx, []*marketintelv1.MarketEvent{event})
}

func (w *Writer) Ping(ctx context.Context) error { return w.conn.Ping(ctx) }
func (w *Writer) Close() error                   { return w.conn.Close() }

func eventValues(event *marketintelv1.MarketEvent) []any {
	var price, bidPrice, askPrice float64
	var quantity int64
	var side string
	var barOpen, barHigh, barLow, barClose, barVolume float64

	switch payload := event.GetPayload().(type) {
	case *marketintelv1.MarketEvent_Trade:
		price = payload.Trade.GetPrice()
		quantity = payload.Trade.GetQuantity()
		side = enumName(payload.Trade.GetSide().String(), "EVENT_SIDE_")
	case *marketintelv1.MarketEvent_Quote:
		bidPrice = payload.Quote.GetBidPrice()
		askPrice = payload.Quote.GetAskPrice()
	case *marketintelv1.MarketEvent_Bar:
		barOpen = payload.Bar.GetOpen()
		barHigh = payload.Bar.GetHigh()
		barLow = payload.Bar.GetLow()
		barClose = payload.Bar.GetClose()
		barVolume = payload.Bar.GetVolume()
	}

	return []any{
		event.GetEventId(),
		event.GetEntityId(),
		enumName(event.GetEntityType().String(), "ENTITY_TYPE_"),
		enumName(event.GetEventType().String(), "EVENT_TYPE_"),
		event.GetEventTsUs(),
		event.GetIngestTsUs(),
		event.GetSeq(),
		event.GetSource(),
		event.GetSchemaVersion(),
		price,
		quantity,
		side,
		bidPrice,
		askPrice,
		barOpen,
		barHigh,
		barLow,
		barClose,
		barVolume,
	}
}

func enumName(value, prefix string) string {
	return strings.TrimPrefix(value, prefix)
}
