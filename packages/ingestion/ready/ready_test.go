package ready

import (
	"context"
	"errors"
	"testing"
)

func TestNotReadyUntilSet(t *testing.T) {
	r := New()
	ok, details := r.Snapshot(context.Background())
	if ok {
		t.Fatal("expected not ready")
	}
	if details["service"] != "starting" {
		t.Fatalf("details = %v", details)
	}
}

func TestChecksDetermineReadiness(t *testing.T) {
	r := New()
	r.SetReady(true)
	r.AddCheck("redis", func(context.Context) error { return nil })
	if ok, _ := r.Snapshot(context.Background()); !ok {
		t.Fatal("expected ready with passing check")
	}

	r.AddCheck("clickhouse", func(context.Context) error { return errors.New("down") })
	ok, details := r.Snapshot(context.Background())
	if ok {
		t.Fatal("expected not ready with failing check")
	}
	if details["clickhouse"] != "down" {
		t.Fatalf("details = %v", details)
	}
}
