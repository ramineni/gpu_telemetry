package client

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"gputelemetry/internal/mq/broker"
	"gputelemetry/internal/mq/wal"
	mqv1 "gputelemetry/proto/mq/v1"
)

// liveBroker is a real broker that can be stopped and started again on the
// same address and disk, like a restarted pod.
type liveBroker struct {
	dir, addr string
	srv       *grpc.Server
	q         *broker.Queue
	main      *wal.Log
	dead      *wal.Log
}

func (b *liveBroker) start(t *testing.T) {
	t.Helper()
	open := func(name string, segment, limit int64) *wal.Log {
		l, err := wal.Open(wal.Options{Dir: filepath.Join(b.dir, name), SegmentBytes: segment, MaxBytes: limit, CheckpointInterval: 50 * time.Millisecond, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	b.main, b.dead = open("log", 1<<20, 1<<30), open("dead", 1<<20, 1<<28)
	var err error
	b.q, err = broker.New(broker.Options{Log: b.main, DeadLetter: b.dead, LeaseTTL: 2 * time.Second, MaxFetchWait: 200 * time.Millisecond, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	var l net.Listener
	for i := 0; ; i++ { // the port may take a moment to be free again
		if l, err = net.Listen("tcp", b.addr); err == nil {
			break
		}
		if i > 100 {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	b.addr = l.Addr().String()
	b.srv = grpc.NewServer()
	mqv1.RegisterQueueServiceServer(b.srv, broker.NewServer(b.q))
	go b.srv.Serve(l)
}

func (b *liveBroker) stop(t *testing.T) {
	t.Helper()
	b.srv.Stop()
	b.q.Close()
	if err := b.main.Close(); err != nil {
		t.Error(err)
	}
	if err := b.dead.Close(); err != nil {
		t.Error(err)
	}
}

// Three real brokers, streamers and collectors, and one broker stopped and
// restarted in the middle. Every message that a streamer was told is stored
// must be consumed at least once.
func TestEveryPublishedMessageIsConsumedDespiteABrokerRestart(t *testing.T) {
	const streamers, batchesEach, perBatch = 3, 60, 5
	brokers := make([]*liveBroker, 3)
	var addrs []string
	for i := range brokers {
		brokers[i] = &liveBroker{dir: t.TempDir(), addr: "127.0.0.1:0"}
		brokers[i].start(t)
		addrs = append(addrs, brokers[i].addr)
	}
	t.Cleanup(func() {
		for _, b := range brokers {
			b.stop(t)
		}
	})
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
	var wg sync.WaitGroup
	for p := range streamers {
		wg.Go(func() {
			prod := fastStreamerClient(t, r, func(o *StreamerClientOptions) { o.AttemptTimeout = time.Second })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for n := range batchesEach {
				batch := make([]Message, perBatch)
				for i := range batch {
					batch[i] = Message{ID: fmt.Sprintf("p%d-b%d-m%d", p, n, i), Payload: []byte("data")}
				}
				if err := prod.Publish(ctx, batch); err != nil {
					t.Errorf("streamer %d: %v", p, err)
					return
				}
				published.Add(1)
				time.Sleep(5 * time.Millisecond)
			}
		})
	}

	// Stop one broker a third of the way through, and bring it back later.
	require.Eventually(t, func() bool { return published.Load() >= streamers*batchesEach/3 }, 20*time.Second, tick, "a third of the batches")
	brokers[1].stop(t)
	time.Sleep(300 * time.Millisecond)
	brokers[1].start(t)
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
