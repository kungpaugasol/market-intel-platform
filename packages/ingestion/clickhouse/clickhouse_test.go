package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
)

type fakeBatch struct {
	rows      [][]any
	aborted   bool
	sent      bool
	closed    bool
	appendErr error
	sendErr   error
}

func (b *fakeBatch) Append(v ...any) error {
	if b.appendErr != nil {
		return b.appendErr
	}
	row := make([]any, len(v))
	copy(row, v)
	b.rows = append(b.rows, row)
	return nil
}
func (b *fakeBatch) Send() error  { b.sent = true; return b.sendErr }
func (b *fakeBatch) Abort() error { b.aborted = true; return nil }
func (b *fakeBatch) Close() error { b.closed = true; return nil }

type fakeConn struct {
	queries []string
	batch   *fakeBatch
	execErr error
}

func (c *fakeConn) Exec(_ context.Context, query string, _ ...any) error {
	c.queries = append(c.queries, query)
	return c.execErr
}
func (c *fakeConn) PrepareBatch(_ context.Context, query string) (Batch, error) {
	c.queries = append(c.queries, query)
	if c.batch == nil {
		c.batch = &fakeBatch{}
	}
	return c.batch, nil
}
func (c *fakeConn) Ping(context.Context) error { return nil }
func (c *fakeConn) Close() error               { return nil }

func tradeEvent() *marketintelv1.MarketEvent {
	return &marketintelv1.MarketEvent{
		EventId:       "abc",
		EntityId:      "AAPL",
		EntityType:    marketintelv1.EntityType_ENTITY_TYPE_EQUITY,
		EventType:     marketintelv1.EventType_EVENT_TYPE_TRADE,
		EventTsUs:     100,
		IngestTsUs:    200,
		Seq:           3,
		Source:        "feed-a",
		SchemaVersion: "1.0",
		Payload: &marketintelv1.MarketEvent_Trade{
			Trade: &marketintelv1.Trade{
				Price:    101.5,
				Quantity: 7,
				Side:     marketintelv1.EventSide_EVENT_SIDE_BUY,
			},
		},
	}
}

func TestEnsureSchemaUsesReplacingMergeTreeByEventID(t *testing.T) {
	conn := &fakeConn{}
	w := NewWriterWithConn(conn, "market_events")
	if err := w.EnsureSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	q := conn.queries[0]
	if !strings.Contains(q, "ReplacingMergeTree(ingest_ts_us)") {
		t.Fatalf("schema missing ReplacingMergeTree version: %s", q)
	}
	if !strings.Contains(q, "ORDER BY event_id") {
		t.Fatalf("schema missing ORDER BY event_id: %s", q)
	}
	if !strings.Contains(q, "CREATE TABLE IF NOT EXISTS market_events") {
		t.Fatalf("unexpected schema: %s", q)
	}
}

func TestWriteEventsAppendsAllColumns(t *testing.T) {
	conn := &fakeConn{}
	w := NewWriterWithConn(conn, "market_events")
	if err := w.WriteEvents(context.Background(), []*marketintelv1.MarketEvent{tradeEvent()}); err != nil {
		t.Fatal(err)
	}
	if len(conn.batch.rows) != 1 {
		t.Fatalf("rows = %d", len(conn.batch.rows))
	}
	row := conn.batch.rows[0]
	if len(row) != 19 {
		t.Fatalf("columns = %d, want 19", len(row))
	}
	if row[0] != "abc" || row[1] != "AAPL" || row[9] != 101.5 || row[11] != "BUY" {
		t.Fatalf("unexpected row: %v", row)
	}
	if !conn.batch.sent || !conn.batch.closed {
		t.Fatal("batch must be sent and closed")
	}
}

func TestWriteEventsRejectsMissingIDs(t *testing.T) {
	conn := &fakeConn{}
	w := NewWriterWithConn(conn, "market_events")
	if err := w.WriteEvents(context.Background(), []*marketintelv1.MarketEvent{{}}); err == nil {
		t.Fatal("expected error")
	}
	if conn.batch != nil {
		t.Fatal("must validate before preparing a batch")
	}
}

func TestWriteEventsAbortsOnAppendError(t *testing.T) {
	conn := &fakeConn{batch: &fakeBatch{appendErr: errors.New("bad")}}
	w := NewWriterWithConn(conn, "market_events")
	if err := w.WriteEvents(context.Background(), []*marketintelv1.MarketEvent{tradeEvent()}); err == nil {
		t.Fatal("expected append error")
	}
	if !conn.batch.aborted {
		t.Fatal("batch must be aborted")
	}
}
