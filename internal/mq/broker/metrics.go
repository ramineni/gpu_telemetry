package broker

import (
	"github.com/prometheus/client_golang/prometheus"

	"gputelemetry/internal/mq/wal"
)

// Collector reports a Queue's state to Prometheus. Values are read when
// Prometheus scrapes, so the queue's hot paths do no extra work.
type Collector struct {
	q          *Queue
	main, dead interface{ Stats() wal.Stats }

	gauges   map[string]*prometheus.Desc
	counters map[string]*prometheus.Desc
}

// NewCollector returns a collector for q. main and dead are the two logs.
func NewCollector(q *Queue, main, dead interface{ Stats() wal.Stats }) *Collector {
	desc := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc("mq_broker_"+name, help, nil, nil)
	}
	return &Collector{
		q: q, main: main, dead: dead,
		gauges: map[string]*prometheus.Desc{
			"pending":         desc("pending_messages", "Messages stored and not yet acknowledged."),
			"leased":          desc("leased_messages", "Messages currently held by a collector."),
			"redelivery":      desc("redelivery_messages", "Expired messages waiting to be handed out again."),
			"waiting":         desc("waiting_fetches", "Fetch calls waiting for a message. Many means collectors are idle, which is healthy; none while messages are pending means collectors are busy or not fetching."),
			"quarantined":     desc("quarantined_messages", "Unreadable messages that are skipped but kept on disk."),
			"disk_bytes":      desc("disk_bytes", "Disk space used by the main log."),
			"segments":        desc("segments", "Segment files in the main log."),
			"dead_disk_bytes": desc("dead_letter_disk_bytes", "Disk space used by the dead-letter log."),
			"dead_pending":    desc("dead_letter_messages", "Messages in the dead-letter log."),
			"recovered_bytes": desc("recovered_dropped_bytes", "Damaged bytes cut from the end of a log when the broker started (main and dead-letter log). Above zero means a crash interrupted a write."),
		},
		counters: map[string]*prometheus.Desc{
			"published":    desc("published_messages_total", "Messages stored."),
			"delivered":    desc("delivered_messages_total", "Deliveries, including redeliveries."),
			"redelivered":  desc("redelivered_messages_total", "Deliveries after the first."),
			"acked":        desc("acked_messages_total", "Messages acknowledged."),
			"expired":      desc("expired_leases_total", "Leases that ended without an acknowledgement."),
			"dead":         desc("dead_lettered_messages_total", "Messages moved to the dead-letter log after too many attempts."),
			"dead_dropped": desc("dead_letter_dropped_messages_total", "Messages dropped because the dead-letter log was full."),
			"lost":         desc("lost_messages_total", "Unreadable messages dropped because more were already being kept on disk."),
			"busy":         desc("busy_rejections_total", "Publishes turned away because too many were in flight."),
			"checkpoint":   desc("checkpoint_failures_total", "Failed saves of acknowledgements (main and dead-letter log). A crash then redelivers everything acknowledged since the last save that worked."),
		},
	}
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range c.gauges {
		ch <- d
	}
	for _, d := range c.counters {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	s, m, d := c.q.Stats(), c.main.Stats(), c.dead.Stats()
	gauge := func(name string, v float64) {
		ch <- prometheus.MustNewConstMetric(c.gauges[name], prometheus.GaugeValue, v)
	}
	counter := func(name string, v uint64) {
		ch <- prometheus.MustNewConstMetric(c.counters[name], prometheus.CounterValue, float64(v))
	}
	gauge("pending", float64(s.Pending))
	gauge("leased", float64(s.Leased))
	gauge("redelivery", float64(s.Redelivery))
	gauge("waiting", float64(s.Waiting))
	gauge("quarantined", float64(s.Quarantined))
	gauge("disk_bytes", float64(m.Bytes))
	gauge("segments", float64(m.Segments))
	gauge("dead_disk_bytes", float64(d.Bytes))
	gauge("dead_pending", float64(d.Pending))
	gauge("recovered_bytes", float64(m.RecoveredDroppedBytes+d.RecoveredDroppedBytes))
	counter("published", s.Published)
	counter("delivered", s.Delivered)
	counter("redelivered", s.Redelivered)
	counter("acked", s.Acked)
	counter("expired", s.Expired)
	counter("dead", s.DeadLettered)
	counter("dead_dropped", s.DeadLetterDropped)
	counter("busy", s.BusyRejections)
	counter("lost", s.Lost)
	counter("checkpoint", m.CheckpointFailures+d.CheckpointFailures)
}
