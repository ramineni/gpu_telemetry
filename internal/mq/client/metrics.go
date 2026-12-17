package client

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics counts what the StreamerClient and CollectorClient do. A nil *Metrics is valid
// and records nothing.
type Metrics struct {
	publishes       *prometheus.CounterVec
	attempts        *prometheus.CounterVec
	publishDuration prometheus.Histogram
	brokers         *prometheus.GaugeVec
	batches         *prometheus.CounterVec
	messages        prometheus.Counter
	fetchErrors     prometheus.Counter
	handlerDuration prometheus.Histogram
}

// NewMetrics registers the client metrics with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		publishes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mq_client_publish_total", Help: "Publish calls by result: ok, invalid, cancelled, closed.",
		}, []string{"result"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mq_client_publish_attempts_total", Help: "Attempts on a single broker by result: ok, retryable, permanent. Retries and failovers show up here.",
		}, []string{"result"}),
		publishDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "mq_client_publish_duration_seconds", Help: "Time until a publish succeeded, including retries.",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 8),
		}),
		brokers: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "mq_client_brokers", Help: "Brokers currently known.",
		}, []string{"role"}),
		batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mq_client_batches_total", Help: "Collector batches by result: acked, handler_error, ack_failed.",
		}, []string{"result"}),
		messages: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mq_client_messages_total", Help: "Messages handed to the handler.",
		}),
		fetchErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mq_client_fetch_errors_total", Help: "Failed fetches.",
		}),
		handlerDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "mq_client_handler_duration_seconds", Help: "Handler time per batch.",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 8),
		}),
	}
	reg.MustRegister(m.publishes, m.attempts, m.publishDuration, m.brokers, m.batches, m.messages, m.fetchErrors, m.handlerDuration)
	return m
}

func (m *Metrics) publish(result string, d time.Duration) {
	if m == nil {
		return
	}
	m.publishes.WithLabelValues(result).Inc()
	if result == "ok" {
		m.publishDuration.Observe(d.Seconds())
	}
}

func (m *Metrics) attempt(result string) {
	if m != nil {
		m.attempts.WithLabelValues(result).Inc()
	}
}

func (m *Metrics) setBrokers(role string, n int) {
	if m != nil {
		m.brokers.WithLabelValues(role).Set(float64(n))
	}
}

func (m *Metrics) batch(result string) {
	if m != nil {
		m.batches.WithLabelValues(result).Inc()
	}
}

func (m *Metrics) delivered(n int) {
	if m != nil {
		m.messages.Add(float64(n))
	}
}

func (m *Metrics) fetchError() {
	if m != nil {
		m.fetchErrors.Inc()
	}
}

func (m *Metrics) handled(d time.Duration) {
	if m != nil {
		m.handlerDuration.Observe(d.Seconds())
	}
}
