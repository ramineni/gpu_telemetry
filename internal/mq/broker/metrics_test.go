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
`
		if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
			"mq_broker_acked_messages_total", "mq_broker_expired_leases_total", "mq_broker_leased_messages",
			"mq_broker_pending_messages", "mq_broker_published_messages_total", "mq_broker_redelivered_messages_total"); err != nil {
			t.Error(err)
		}
		if n, err := testutil.GatherAndCount(reg); err != nil || n != 16 {
			t.Errorf("collector reported %d metrics (%v), want 16", n, err)
		}
	})
}
