// Package system holds tests that run several parts of the pipeline together:
// streamers, brokers, collectors and PostgreSQL. They need a PostgreSQL
// server; see package storetest. Everything runs inside the test process, so
// they check how the parts work together, not how they are deployed.
package system

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/api"
	"gputelemetry/internal/collector"
	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/mq/mqtest"
	"gputelemetry/internal/store/storetest"
	"gputelemetry/internal/streamer"
)

var quiet = slog.New(slog.DiscardHandler)

// pipeline is brokers and a database, with streamers and collectors that can be added.
type pipeline struct {
	t        *testing.T
	db       *storetest.Database
	brokers  []*mqtest.Broker
	resolver client.Resolver
	rec      *streamer.Recording
}

func newPipeline(t *testing.T, brokers int) *pipeline {
	t.Helper()
	db := storetest.New(t) // skips the test without a PostgreSQL server
	p := &pipeline{t: t, db: db}
	var addrs []string
	for range brokers {
		b := mqtest.New(t)
		p.brokers = append(p.brokers, b)
		addrs = append(addrs, b.Addr)
	}
	p.resolver = client.Static(addrs...)

	files, err := filepath.Glob("../../data/*.csv")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	f, err := os.Open(files[0])
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	p.rec, err = streamer.LoadRecording(f)
	require.NoError(t, err)
	return p
}

// confirmedIDs is the set of message IDs that a broker confirmed, shared by all streamers.
type confirmedIDs struct {
	mu  sync.Mutex
	ids map[string]struct{}
}

func newConfirmedIDs() *confirmedIDs { return &confirmedIDs{ids: map[string]struct{}{}} }

func (c *confirmedIDs) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.ids)
}

// confirmingPublisher passes batches to the real client and notes the ones a broker confirmed.
type confirmingPublisher struct {
	inner streamer.Publisher
	set   *confirmedIDs
}

func (c confirmingPublisher) Publish(ctx context.Context, msgs []client.Message) error {
	if err := c.inner.Publish(ctx, msgs); err != nil {
		return err
	}
	c.set.mu.Lock()
	defer c.set.mu.Unlock()
	for _, m := range msgs {
		c.set.ids[m.ID] = struct{}{}
	}
	return nil
}

// startStreamers runs one streamer for each ID, sharing the recording between
// them. They send every interval. The returned function stops them.
func (p *pipeline) startStreamers(ids []string, interval time.Duration, sent *confirmedIDs) (stop func()) {
	p.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, id := range ids {
		queue, err := client.NewStreamerClient(p.resolver, client.StreamerClientOptions{
			AttemptTimeout: time.Second, BackoffMin: 5 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
			Cooldown: 200 * time.Millisecond, RefreshInterval: 50 * time.Millisecond, Logger: quiet,
		})
		require.NoError(p.t, err)
		s, err := streamer.New(p.rec, streamer.StaticPeers(ids...), confirmingPublisher{inner: queue, set: sent}, streamer.Options{
			SelfID: id, Interval: interval, PublishTimeout: 10 * time.Second, Logger: quiet,
		})
		require.NoError(p.t, err)
		wg.Go(func() { _ = s.Run(ctx); _ = queue.Close() })
	}
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); wg.Wait() }) }
	p.t.Cleanup(stop)
	return stop
}

// startCollector runs one collector until the returned function is called.
func (p *pipeline) startCollector() (stop func()) {
	p.t.Helper()
	c := collector.New(p.db.TelemetryDB, collector.Options{Logger: quiet})
	cc, err := client.NewCollectorClient(p.resolver, client.CollectorClientOptions{
		FetchWait: 100 * time.Millisecond, ErrorBackoffMin: 20 * time.Millisecond, ErrorBackoffMax: 200 * time.Millisecond,
		RefreshInterval: 50 * time.Millisecond, AckTimeout: time.Second, ShutdownGrace: 2 * time.Second,
		CanFetch: p.db.Ping, Logger: quiet,
	})
	require.NoError(p.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = cc.Run(ctx, c.HandleBatch) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	p.t.Cleanup(stop)
	return stop
}

func (p *pipeline) pendingInBrokers() (n int) {
	for _, b := range p.brokers {
		n += b.Queue.Stats().Pending
	}
	return n
}

func TestEveryReadingOfTheRecordingReachesPostgreSQLOnce(t *testing.T) {
	p := newPipeline(t, 3)
	ids := []string{"10.244.0.1", "10.244.0.2", "10.244.0.3"}
	sent := newConfirmedIDs()
	p.startStreamers(ids, time.Hour, sent) // one pass each
	p.startCollector()
	p.startCollector()

	want := p.rec.Readings()
	require.Eventually(t, func() bool { return p.db.Count(t, "telemetry") == want }, 30*time.Second, 50*time.Millisecond,
		"all %d readings of one pass to be saved", want)
	assert.Equal(t, len(p.rec.GPUs), p.db.Count(t, "gpus"))
	assert.Equal(t, want, sent.count(), "the brokers confirmed every reading, and each exactly once across the three streamers")
	require.Eventually(t, func() bool { return p.pendingInBrokers() == 0 }, 10*time.Second, 50*time.Millisecond, "every message to be acknowledged")

	var full int
	require.NoError(t, p.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM (SELECT gpu_uuid FROM telemetry GROUP BY gpu_uuid HAVING count(*) = 10) g`).Scan(&full))
	assert.Equal(t, len(p.rec.GPUs), full, "every GPU has all ten metrics")

	g := p.rec.GPUs[len(p.rec.GPUs)/2]
	m := g.Metrics[2]
	var value float64
	var host string
	require.NoError(t, p.db.Pool.QueryRow(context.Background(),
		`SELECT t.value, g.hostname FROM telemetry t JOIN gpus g ON g.uuid = t.gpu_uuid WHERE t.gpu_uuid = $1 AND t.metric_name = $2`,
		g.UUID, m.Name).Scan(&value, &host))
	assert.Equal(t, m.Value, value, "the value arrives unchanged")
	assert.Equal(t, g.Hostname, host)
}

// Streamers send continuously. A broker stops and comes back, and a collector
// stops. Every reading that a broker confirmed must still reach the database.
func TestNoConfirmedReadingIsLostWhenABrokerRestartsAndACollectorStops(t *testing.T) {
	p := newPipeline(t, 3)
	sent := newConfirmedIDs()
	stopStreamers := p.startStreamers([]string{"10.244.0.1", "10.244.0.2"}, 250*time.Millisecond, sent)
	stopFirst := p.startCollector()
	p.startCollector()

	// The steps are counted in confirmed passes, not in time, so the test does
	// the same on a slow machine as on a fast one.
	passes := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return sent.count() >= n*p.rec.Readings() }, 60*time.Second, 20*time.Millisecond, "%d passes to be confirmed", n)
	}
	passes(1)
	p.brokers[1].Stop(t) // a broker pod restarts
	passes(2)            // a pass went to the other two brokers
	stopFirst()          // a collector is scaled down
	p.brokers[1].Start(t)
	passes(3)
	stopStreamers()
	p.startCollector() // and another is scaled up

	published := sent.count()
	require.Greater(t, published, 2*p.rec.Readings(), "several passes were confirmed")
	require.Eventually(t, func() bool { return p.pendingInBrokers() == 0 }, 60*time.Second, 50*time.Millisecond, "the brokers to be drained")

	rows, err := p.db.Pool.Query(context.Background(), `SELECT gpu_uuid, metric_name, ts FROM telemetry`)
	require.NoError(t, err)
	defer rows.Close()
	saved := map[string]struct{}{}
	for rows.Next() {
		var uuid, metric string
		var ts time.Time
		require.NoError(t, rows.Scan(&uuid, &metric, &ts))
		saved[fmt.Sprintf("%s/%s/%d", uuid, metric, ts.UnixMicro())] = struct{}{} // the streamer's message ID
	}
	require.NoError(t, rows.Err())

	missing := 0
	for id := range sent.ids {
		if _, ok := saved[id]; !ok {
			missing++
		}
	}
	assert.Zero(t, missing, "readings confirmed by a broker but missing from the database")
	t.Logf("%d readings confirmed, %d saved", published, len(saved))
}

// The API shows what the rest of the pipeline saved: every GPU of the
// recording, and for one GPU the readings of one pass, found by a time range
// whose two ends are that pass's time.
func TestTheAPIServesWhatTheStreamersSent(t *testing.T) {
	p := newPipeline(t, 3)
	p.startStreamers([]string{"10.244.0.1", "10.244.0.2"}, time.Hour, newConfirmedIDs()) // one pass each
	p.startCollector()
	want := p.rec.Readings()
	require.Eventually(t, func() bool { return p.db.Count(t, "telemetry") == want }, 30*time.Second, 50*time.Millisecond)

	srv := httptest.NewServer(api.New(api.Options{Reader: p.db}).Handler())
	t.Cleanup(srv.Close)
	get := func(path string, into any) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
		require.NoError(t, json.NewDecoder(resp.Body).Decode(into))
	}

	var gpus struct {
		GPUs []struct{ UUID string } `json:"gpus"`
	}
	get("/api/v1/gpus", &gpus)
	assert.Len(t, gpus.GPUs, len(p.rec.GPUs), "every GPU of the recording is listed")

	// One pass is one time, because a streamer stamps a whole pass alike, so
	// both ends of the range being that time must give the GPU's 10 readings.
	var passTime time.Time
	require.NoError(t, p.db.Pool.QueryRow(context.Background(),
		`SELECT ts FROM telemetry WHERE gpu_uuid = $1 LIMIT 1`, gpus.GPUs[0].UUID).Scan(&passTime))
	at := url.QueryEscape(passTime.UTC().Format(time.RFC3339Nano))
	var page struct {
		Readings []struct {
			MetricName string  `json:"metric_name"`
			Value      float64 `json:"value"`
		} `json:"readings"`
	}
	get("/api/v1/gpus/"+url.PathEscape(gpus.GPUs[0].UUID)+"/telemetry?start_time="+at+"&end_time="+at, &page)
	assert.Len(t, page.Readings, 10, "start_time and end_time are both included")
	names := map[string]bool{}
	for _, r := range page.Readings {
		names[r.MetricName] = true
	}
	assert.Len(t, names, 10, "one reading for each metric")
}
