// Package metrics exposes Prometheus metrics for the ingestion plane.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "http",
			Name:      "requests_total",
			Help:      "Total number of HTTP requests processed.",
		},
		[]string{"method", "route", "status"},
	)

	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "marketintel",
			Subsystem: "http",
			Name:      "request_duration_seconds",
			Help:      "HTTP request latency in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"method", "route"},
	)

	InFlight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "marketintel",
			Subsystem: "http",
			Name:      "in_flight_requests",
			Help:      "Current number of in-flight HTTP requests.",
		},
	)

	IngestReadTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "ingest",
			Name:      "events_read_total",
			Help:      "Total number of events read from a feed.",
		},
		[]string{"source"},
	)

	IngestPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "ingest",
			Name:      "events_published_total",
			Help:      "Total number of events successfully published.",
		},
		[]string{"source", "topic"},
	)

	IngestErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "ingest",
			Name:      "errors_total",
			Help:      "Total number of ingestion errors by stage.",
		},
		[]string{"source", "stage"},
	)

	IngestLateTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "ingest",
			Name:      "late_events_total",
			Help:      "Total number of events observed below the watermark.",
		},
		[]string{"source"},
	)

	ConsumerRecordsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "consumer",
			Name:      "records_total",
			Help:      "Total number of Kafka records polled.",
		},
		[]string{"topic"},
	)

	ConsumerCommittedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "consumer",
			Name:      "records_committed_total",
			Help:      "Total number of Kafka records committed.",
		},
		[]string{"group"},
	)

	ConsumerErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "marketintel",
			Subsystem: "consumer",
			Name:      "errors_total",
			Help:      "Total number of consumer errors by stage.",
		},
		[]string{"stage"},
	)
)

func Handler() http.Handler {
	return promhttp.Handler()
}

func InstrumentHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		InFlight.Inc()
		defer InFlight.Dec()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}

		RequestsTotal.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
		RequestDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
