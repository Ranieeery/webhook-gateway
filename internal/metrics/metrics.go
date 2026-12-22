// Package metrics defines the Prometheus metrics exposed on the admin port.
package metrics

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

	Ingested = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_ingest_requests_total",
		Help: "Webhooks received, by result.",
	}, []string{"result"})
	IngestDuration = factory.NewHistogram(prometheus.HistogramOpts{
		Name:    "gateway_ingest_duration_seconds",
		Help:    "Time to answer a webhook, including the database write.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
	})
	Attempts = factory.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_delivery_attempts_total",
		Help: "Delivery attempts, by the resulting delivery status.",
	}, []string{"status"})
	AttemptDuration = factory.NewHistogram(prometheus.HistogramOpts{
		Name:    "gateway_delivery_attempt_duration_seconds",
		Help:    "Time the destination took to answer.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
	})
	EndToEnd = factory.NewHistogram(prometheus.HistogramOpts{
		Name:    "gateway_end_to_end_seconds",
		Help:    "Time between receiving an event and its successful delivery.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 20),
	})
	InFlight = factory.NewGauge(prometheus.GaugeOpts{
		Name: "gateway_deliveries_in_flight",
		Help: "Requests to destinations currently running in this process.",
	})
	Backlog = factory.NewGauge(prometheus.GaugeOpts{
		Name: "gateway_deliveries_pending",
		Help: "Pending deliveries in the database, shared by every instance.",
	})
	// Unlike the rate of failures, it keeps growing while retries are hours apart.
	OldestPending = factory.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_destination_oldest_pending_seconds",
		Help: "How long the oldest undelivered event of each active destination has waited.",
	}, []string{"destination", "source"})
)

func init() {
	// Counters start at zero instead of missing, so the first increment is not lost by rate().
	for _, result := range []string{"accepted", "duplicate", "unauthenticated", "unknown_source", "bad_request", "error"} {
		Ingested.WithLabelValues(result)
	}
	for _, status := range []string{"delivered", "pending", "dead"} {
		Attempts.WithLabelValues(status)
	}
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

func Handler() http.Handler { return promhttp.HandlerFor(registry, promhttp.HandlerOpts{}) }
