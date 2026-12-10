package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/ready"
)

func TestHealth(t *testing.T) {
	rec := httptest.NewRecorder()
	NewRouter(ready.New()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestReadyReflectsRegistry(t *testing.T) {
	reg := ready.New()
	router := NewRouter(reg)

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("starting /ready status = %d, want 503", rec.Code)
	}

	reg.SetReady(true)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready /ready status = %d, want 200", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ready" {
		t.Fatalf("body = %v", body)
	}
}

func TestReadyReportsFailingCheck(t *testing.T) {
	reg := ready.New()
	reg.SetReady(true)
	reg.AddCheck("redis", func(context.Context) error { return errDown })
	rec := httptest.NewRecorder()
	NewRouter(reg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

var errDown = &downError{}

type downError struct{}

func (*downError) Error() string { return "down" }
