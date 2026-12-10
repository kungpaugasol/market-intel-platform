// Package server exposes health, readiness, and metrics for the serving edge.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/config"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/metrics"
	"github.com/kungpaugasol/market-intel-platform/packages/ingestion/ready"
)

func HealthHandler(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "healthy"})
}

func ReadinessHandler(registry *ready.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ok, details := registry.Snapshot(r.Context())
		status := "ready"
		code := http.StatusOK
		if !ok {
			status = "not_ready"
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, map[string]any{"status": status, "checks": details})
	}
}

func NewRouter(registry *ready.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", HealthHandler)
	mux.Handle("GET /ready", ReadinessHandler(registry))
	mux.Handle("GET /metrics", metrics.Handler())
	return metrics.InstrumentHandler(mux)
}

func Serve(cfg config.Config, registry *ready.Registry, logger *slog.Logger) error {
	srv := &http.Server{
		Addr:         cfg.Addr(),
		Handler:      NewRouter(registry),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", srv.Addr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	logger.Info("server stopped cleanly")
	return nil
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
