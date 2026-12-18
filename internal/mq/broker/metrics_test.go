package broker

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestCollector(t *testing.T) {
	run(t, nil, func(e *env) {
		e.publish(0, 3)
		e.ack(e.fetch(1)...)
		e.fetch(1)
		time.Sleep(ttl) // message 1 expires
		e.fetch(1)

		reg := prometheus.NewRegistry()
		reg.MustRegister(NewCollector(e.q, e.log, e.dead))
		want := `
# HELP mq_broker_acked_messages_total Messages acknowledged.
# TYPE mq_broker_acked_messages_total counter
mq_broker_acked_messages_total 1
# HELP mq_broker_expired_leases_total Leases that ended without an acknowledgement.
# TYPE mq_broker_expired_leases_total counter
mq_broker_expired_leases_total 1
# HELP mq_broker_leased_messages Messages currently held by a collector.
# TYPE mq_broker_leased_messages gauge
mq_broker_leased_messages 1
# HELP mq_broker_pending_messages Messages stored and not yet acknowledged.
# TYPE mq_broker_pending_messages gauge
mq_broker_pending_messages 2
# HELP mq_broker_published_messages_total Messages stored.
# TYPE mq_broker_published_messages_total counter
mq_broker_published_messages_total 3
# HELP mq_broker_redelivered_messages_total Deliveries after the first.
# TYPE mq_broker_redelivered_messages_total counter
mq_broker_redelivered_messages_total 1
# HELP mq_broker_waiting_fetches Fetch calls waiting for a message. Many means collectors are idle, which is healthy; none while messages are pending means collectors are busy or not fetching.
# TYPE mq_broker_waiting_fetches gauge
mq_broker_waiting_fetches 0
# HELP mq_broker_lost_messages_total Unreadable messages dropped because more were already being kept on disk.
# TYPE mq_broker_lost_messages_total counter
mq_broker_lost_messages_total 0
# HELP mq_broker_checkpoint_failures_total Failed saves of acknowledgements (main and dead-letter log). A crash then redelivers everything acknowledged since the last save that worked.
# TYPE mq_broker_checkpoint_failures_total counter
mq_broker_checkpoint_failures_total 0
# HELP mq_broker_recovered_dropped_bytes Damaged bytes cut from the end of a log when the broker started (main and dead-letter log). Above zero means a crash interrupted a write.
# TYPE mq_broker_recovered_dropped_bytes gauge
mq_broker_recovered_dropped_bytes 0
`
		if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
			"mq_broker_acked_messages_total", "mq_broker_expired_leases_total", "mq_broker_leased_messages",
			"mq_broker_pending_messages", "mq_broker_published_messages_total", "mq_broker_redelivered_messages_total",
			"mq_broker_checkpoint_failures_total", "mq_broker_recovered_dropped_bytes", "mq_broker_lost_messages_total", "mq_broker_waiting_fetches"); err != nil {
			t.Error(err)
		}
		if n, err := testutil.GatherAndCount(reg); err != nil || n != 20 {
			t.Errorf("collector reported %d metrics (%v), want 20", n, err)
		}
	})
}
