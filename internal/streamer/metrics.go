package streamer

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Reasons a reading was dropped. They are the values of the "reason" label.
const (
	dropTimeout  = "timeout"       // no broker stored it within the publish time limit
	dropRejected = "rejected"      // the broker's API refused it, which retrying cannot fix
	dropError    = "error"         // anything else, such as the client having been closed
	dropEncode   = "encode"        // it could not be turned into a message
	dropDeadline = "pass_deadline" // the pass reached its time limit before this reading was sent
)

// Metrics counts what a Streamer sends and drops. A nil *Metrics is valid and
// records nothing.
type Metrics struct {
	sent         prometheus.Counter
	dropped      *prometheus.CounterVec
	passDuration prometheus.Histogram
	overruns     prometheus.Counter
	peers        prometheus.Gauge
	owned        prometheus.Gauge
	handoff      prometheus.Gauge
}

// NewMetrics registers the streamer metrics with reg. recordedGPUs is how many
// GPUs the recording has, so that owned GPUs can be compared with the total.
func NewMetrics(reg prometheus.Registerer, recordedGPUs int) *Metrics {
	recorded := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "streamer_recorded_gpus", Help: "GPUs in the recording. The streamer_owned_gpus of all streamers should add up to this.",
	})
	recorded.Set(float64(recordedGPUs))
	m := &Metrics{
		sent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "streamer_readings_sent_total", Help: "Readings a broker has stored.",
		}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "streamer_readings_dropped_total", Help: "Readings that could not be sent and were skipped, by reason. Any increase means readings are missing from the database.",
		}, []string{"reason"}),
		passDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "streamer_pass_duration_seconds", Help: "Time to send one pass of this streamer's GPUs.",
			Buckets: prometheus.ExponentialBuckets(0.01, 4, 8),
		}),
		overruns: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "streamer_pass_overruns_total", Help: "Passes that took longer than the interval, so the next one started late.",
		}),
		peers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "streamer_peers", Help: "Streamers in the last known peer list, this one included.",
		}),
		owned: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "streamer_owned_gpus", Help: "GPUs this streamer owns under the last peer list. The streamer_owned_gpus of all streamers should add up to streamer_recorded_gpus.",
		}),
		handoff: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "streamer_handoff_gpus", Help: "GPUs this streamer still sends only because it gave them away at the last change of peer list. Zero when nothing is changing.",
		}),
	}
	for _, r := range []string{dropTimeout, dropRejected, dropError, dropEncode, dropDeadline} {
		m.dropped.WithLabelValues(r) // start at zero, so that "no drops" shows as 0
	}
	reg.MustRegister(recorded, m.sent, m.dropped, m.passDuration, m.overruns, m.peers, m.owned, m.handoff)
	return m
}

func (m *Metrics) sentReadings(n int) {
	if m != nil {
		m.sent.Add(float64(n))
	}
}

func (m *Metrics) droppedReadings(reason string, n int) {
	if m != nil {
		m.dropped.WithLabelValues(reason).Add(float64(n))
	}
}

func (m *Metrics) passTook(d time.Duration, overran bool) {
	if m != nil {
		m.passDuration.Observe(d.Seconds())
		if overran {
			m.overruns.Inc()
		}
	}
}

func (m *Metrics) setPeers(peers, owned int) {
	if m != nil {
		m.peers.Set(float64(peers))
		m.owned.Set(float64(owned))
	}
}

func (m *Metrics) setHandoff(gpus int) {
	if m != nil {
		m.handoff.Set(float64(gpus))
	}
}
