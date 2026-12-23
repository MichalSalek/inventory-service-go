// Package telemetry exposes the metrics and traces of the service. Names and labels match the
// other services of the platform, so its dashboards and alerts work whichever language runs.
package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	registry = prometheus.NewRegistry()
	factory  = promauto.With(registry)
	seconds  = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

	HTTPDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_server_request_duration_seconds", Buckets: seconds,
		Help: "HTTP requests by method, route template and status code",
	}, []string{"method", "route", "status_code"})

	Messages = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "eop_messages_total",
		Help: "Kafka message attempts by outcome: ok, retry (the attempt failed) or dead_letter",
	}, []string{"topic", "event", "outcome"})

	MessageDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Name: "eop_message_duration_seconds", Buckets: seconds,
		Help: "Time a handler took for one attempt",
	}, []string{"topic", "event"})

	InboxDuplicates = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "eop_inbox_duplicates_total",
		Help: "Messages delivered again and skipped by the inbox",
	}, []string{"consumer"})

	OutboxPublished = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "eop_outbox_published_total",
		Help: "Outbox events published to Kafka",
	}, []string{"topic"})

	OutboxPending = factory.NewGauge(prometheus.GaugeOpts{
		Name: "eop_outbox_pending_events",
		Help: "Outbox events not yet published",
	})

	OutboxOldest = factory.NewGauge(prometheus.GaugeOpts{
		Name: "eop_outbox_oldest_pending_seconds",
		Help: "Age of the oldest outbox event not yet published, 0 when there is none",
	})
)

func init() {
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// MetricsHandler serves GET /metrics.
func MetricsHandler() http.Handler { return promhttp.HandlerFor(registry, promhttp.HandlerOpts{}) }
