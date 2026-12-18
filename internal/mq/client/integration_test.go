package client

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"gputelemetry/internal/mq/mqtest"
)

// Three real brokers, streamers and collectors, and one broker stopped and
// restarted in the middle. Every message that a streamer was told is stored
// must be consumed at least once.
func TestEveryPublishedMessageIsConsumedDespiteABrokerRestart(t *testing.T) {
	const streamers, batchesEach, perBatch = 3, 60, 5
	brokers := make([]*mqtest.Broker, 3)
	var addrs []string
	for i := range brokers {
		brokers[i] = mqtest.New(t)
		addrs = append(addrs, brokers[i].Addr)
	}
	r := Static(addrs...)

	var mu sync.Mutex
	seen := map[string]int{}
	handler := func(_ context.Context, batch []Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		for _, d := range batch {
			seen[d.Message.ID]++
		}
		return nil
	}
	for range 3 {
		c := fastCollectorClient(t, r, func(o *CollectorClientOptions) { o.FetchWait = 100 * time.Millisecond })
		run(t, c, handler)
	}

	var published atomic.Int64
	// Every streamer stops at the same batch until the test has stopped a broker,
	// so that the broker goes down while publishing is in progress, whatever the
	// speed of the machine.
	var atWaypoint atomic.Int64
	brokerDown := make(chan struct{})
	var wg sync.WaitGroup
	for p := range streamers {
		wg.Go(func() {
			prod := fastStreamerClient(t, r, func(o *StreamerClientOptions) { o.AttemptTimeout = time.Second })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for n := range batchesEach {
				if n == batchesEach/3 {
					atWaypoint.Add(1)
					<-brokerDown
				}
				batch := make([]Message, perBatch)
				for i := range batch {
					batch[i] = Message{ID: fmt.Sprintf("p%d-b%d-m%d", p, n, i), Payload: []byte("data")}
				}
				if err := prod.Publish(ctx, batch); err != nil {
					t.Errorf("streamer %d: %v", p, err)
					return
				}
				published.Add(1)
			}
		})
	}

	// Stop one broker a third of the way through, and bring it back after
	// another third of the batches went to the other two.
	require.Eventually(t, func() bool { return atWaypoint.Load() == streamers }, 20*time.Second, tick, "every streamer a third of the way")
	brokers[1].Stop(t)
	close(brokerDown)
	require.Eventually(t, func() bool { return published.Load() >= streamers*batchesEach*2/3 }, 20*time.Second, tick, "two thirds of the batches")
	brokers[1].Start(t)
	wg.Wait()

	want := streamers * batchesEach * perBatch
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == want
	}, 30*time.Second, tick, "all %d messages to be consumed", want)
	mu.Lock()
	defer mu.Unlock()
	dups := 0
	for _, n := range seen {
		dups += n - 1
	}
	t.Logf("%d distinct messages consumed, %d deliveries were repeats", len(seen), dups)
}
