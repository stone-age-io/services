package history

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics carry no Thing, subject or query text, so cardinality is bounded by
// the fixed outcome lists.
type Metrics struct {
	messages        *prometheus.CounterVec
	samples         prometheus.Counter
	writeErrors     *prometheus.CounterVec
	requests        *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	inventoryErrors prometheus.Counter
	inventoryAge    prometheus.GaugeFunc
	ageFn           func() float64
}

// NewMetrics registers the service's metrics with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	m := &Metrics{
		messages: f.NewCounterVec(prometheus.CounterOpts{
			Name: "history_messages_total",
			Help: "Messages read from the streams, by outcome: written_metrics, written_events, or the reason one was stored nowhere (skipped_*).",
		}, []string{"outcome"}),
		samples: f.NewCounter(prometheus.CounterOpts{
			Name: "history_samples_written_total", Help: "Samples written to VictoriaMetrics.",
		}),
		writeErrors: f.NewCounterVec(prometheus.CounterOpts{
			Name: "history_write_errors_total",
			Help: "Batches a store refused or did not answer, by store (metrics, events). Their messages are delivered again.",
		}, []string{"store"}),
		requests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "history_requests_total", Help: "Query requests by endpoint and outcome.",
		}, []string{"endpoint", "outcome"}),
		requestDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "history_request_duration_seconds", Help: "Query request duration by endpoint.",
			Buckets: prometheus.DefBuckets,
		}, []string{"endpoint"}),
		inventoryErrors: f.NewCounter(prometheus.CounterOpts{
			Name: "history_inventory_errors_total", Help: "Failed calls to GET /api/me/inventory, refusals included.",
		}),
	}
	m.inventoryAge = f.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "history_inventory_age_seconds",
		Help: "Age of the inventory served at /inventory, or the time since start before the first one. Alert when it passes a few minutes.",
	}, func() float64 {
		if m.ageFn == nil {
			return 0
		}
		return m.ageFn()
	})
	return m
}
