package monitor

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"

	"soa-smart-warehouse/internal/events"
)

type Metrics struct {
	registry    *prometheus.Registry
	processed   *prometheus.CounterVec
	duration    prometheus.Histogram
	writeErrors prometheus.Counter
}

func New(admin *kadm.Client) *Metrics {
	return newMetrics(admin)
}

func newMetrics(admin offsetAdmin) *Metrics {
	metrics := &Metrics{
		registry: prometheus.NewRegistry(),
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "events_processed_total",
			Help: "Warehouse events successfully applied to Cassandra.",
		}, []string{"event_type"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "event_processing_duration_seconds",
			Help: "Duration of warehouse event processing attempts.",
		}),
		writeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cassandra_write_errors_total",
			Help: "Failed Cassandra write operations during event processing.",
		}),
	}
	for _, eventType := range events.Types {
		metrics.processed.WithLabelValues(eventType)
	}
	metrics.registry.MustRegister(metrics.processed, metrics.duration, metrics.writeErrors, lagCollector{admin: admin})
	return metrics
}

func (m *Metrics) Observe(eventType, outcome string, elapsed time.Duration) {
	m.duration.Observe(elapsed.Seconds())
	if outcome == "applied" {
		m.processed.WithLabelValues(eventType).Inc()
	}
}

func (m *Metrics) WriteError() {
	m.writeErrors.Inc()
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func LagHandler(admin *kadm.Client) http.Handler {
	return lagHandler(admin)
}

func lagHandler(admin offsetAdmin) http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(lagCollector{admin: admin})
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}
