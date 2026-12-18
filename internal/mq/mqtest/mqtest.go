// Package mqtest runs real brokers inside a test, on a local port, so that
// tests can stop and restart one the way Kubernetes restarts a pod.
package mqtest

import (
	"log/slog"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	"gputelemetry/internal/mq/broker"
	"gputelemetry/internal/mq/wal"
	mqv1 "gputelemetry/proto/mq/v1"
)

// Broker is a real broker with its own disk. It can be stopped and started
// again on the same address and disk, like a restarted pod, and it keeps the
// messages it had. Leases and waits are short, so that tests need not wait.
type Broker struct {
	// Addr is the host:port the broker listens on. It is fixed by the first Start.
	Addr string
	// Queue is the running broker's queue, for looking at its counts.
	Queue *broker.Queue

	dir     string
	srv     *grpc.Server
	main    *wal.Log
	dead    *wal.Log
	running bool
}

var quiet = slog.New(slog.DiscardHandler)

// New starts a broker on a free local port, with a disk in a folder of the
// test, and stops it when the test ends.
func New(t *testing.T) *Broker {
	t.Helper()
	b := &Broker{dir: t.TempDir(), Addr: "127.0.0.1:0"}
	b.Start(t)
	t.Cleanup(func() {
		if b.running {
			b.Stop(t)
		}
	})
	return b
}

// Start opens the broker's disk and serves on its address. The disk is
// recovered as it was after the last Stop.
func (b *Broker) Start(t *testing.T) {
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
	b.Queue, err = broker.New(broker.Options{Log: b.main, DeadLetter: b.dead, LeaseTTL: 2 * time.Second, MaxFetchWait: 200 * time.Millisecond, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	var l net.Listener
	for i := 0; ; i++ { // the port may take a moment to be free again
		if l, err = net.Listen("tcp", b.Addr); err == nil {
			break
		}
		if i > 100 {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	b.Addr = l.Addr().String()
	b.srv = grpc.NewServer()
	mqv1.RegisterQueueServiceServer(b.srv, broker.NewServer(b.Queue))
	go func() { _ = b.srv.Serve(l) }()
	b.running = true
}

// Stop shuts the broker down and closes its disk, which saves acknowledgements.
func (b *Broker) Stop(t *testing.T) {
	t.Helper()
	b.running = false
	b.srv.Stop()
	b.Queue.Close()
	if err := b.main.Close(); err != nil {
		t.Error(err)
	}
	if err := b.dead.Close(); err != nil {
		t.Error(err)
	}
}
