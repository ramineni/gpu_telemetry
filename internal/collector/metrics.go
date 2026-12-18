package collector

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics counts what a Collector does with the messages it receives. A nil
// *Metrics is valid and records nothing.
type Metrics struct {
	received     prometheus.Counter
	rejected     *prometheus.CounterVec
	saved        prometheus.Counter
	duplicates   prometheus.Counter
	saveErrors   prometheus.Counter
	saveDuration prometheus.Histogram
}

// NewMetrics registers the collector metrics with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "collector_messages_received_total", Help: "Messages handed to the collector, including repeats.",
		}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "collector_messages_rejected_total", Help: "Messages dropped because they cannot be saved, by reason. Any increase means a streamer is sending bad data.",
		}, []string{"reason"}),
		saved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "collector_readings_saved_total", Help: "New readings written to the database.",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "collector_readings_duplicate_total", Help: "Readings the database already had, from redelivered messages.",
		}),
		saveErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "collector_save_errors_total", Help: "Batches the database could not save. They are delivered again.",
		}),
		saveDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "collector_save_duration_seconds", Help: "Time to save one batch, including failed attempts.",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 8),
		}),
	}
	// Start every reason at zero, so that "no rejections" shows as 0, not as missing.
	for _, r := range []string{reasonUnreadable, reasonMissingField, reasonBadValue, reasonBadTimestamp, reasonBadText, reasonRefused} {
		m.rejected.WithLabelValues(r)
	}
	reg.MustRegister(m.received, m.rejected, m.saved, m.duplicates, m.saveErrors, m.saveDuration)
	return m
}

func (m *Metrics) receivedMessages(n int) {
	if m != nil {
		m.received.Add(float64(n))
	}
}

func (m *Metrics) rejectedMessage(reason string) {
	if m != nil {
		m.rejected.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) savedReadings(inserted, duplicates int) {
	if m != nil {
		m.saved.Add(float64(inserted))
		m.duplicates.Add(float64(duplicates))
	}
}

func (m *Metrics) saveFailed() {
	if m != nil {
		m.saveErrors.Inc()
	}
}

func (m *Metrics) saveTook(d time.Duration) {
	if m != nil {
		m.saveDuration.Observe(d.Seconds())
	}
}
