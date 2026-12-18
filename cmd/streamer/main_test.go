package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	mqv1 "gputelemetry/proto/mq/v1"
	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

func noEnv(string) string { return "" }

func TestParseConfigDefaultsAndLists(t *testing.T) {
	c, err := parseConfig([]string{"-recording", "r.csv", "-broker-addrs", "a:9000, b:9000,,", "-self-id", "10.0.0.1", "-peers", "10.0.0.1,10.0.0.2"}, noEnv, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"a:9000", "b:9000"}, c.BrokerAddrs)
	assert.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, c.PeerAddrs)
	assert.Equal(t, 10*time.Second, c.Interval)
	assert.Equal(t, 100, c.BatchSize)
	assert.Equal(t, 1, c.HandoffPasses)
	assert.Equal(t, 5*time.Second, c.PublishTimeout)
	assert.Equal(t, ":9100", c.AdminAddr)
}

func TestParseConfigTakesTheStreamersIDFromTheEnvironment(t *testing.T) {
	env := map[string]string{"STREAMER_SELF_ID": "10.244.1.5", "STREAMER_PEER_DNS": "streamer-peers", "STREAMER_BROKER_DNS": "mq-headless"}
	c, err := parseConfig([]string{"-recording", "r.csv", "-interval", "30s"}, func(k string) string { return env[k] }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "10.244.1.5", c.SelfID)
	assert.Equal(t, "streamer-peers", c.PeerDNS)
	assert.Equal(t, 30*time.Second, c.Interval)
}

func TestParseConfigErrors(t *testing.T) {
	ok := []string{"-recording", "r.csv", "-broker-dns", "mq"}
	for name, args := range map[string][]string{
		"no recording":              {"-broker-dns", "mq"},
		"no brokers":                {"-recording", "r.csv"},
		"peers without an own ID":   append([]string{"-peer-dns", "streamer-peers"}, ok...),
		"fixed peers without an ID": append([]string{"-peers", "a,b"}, ok...),
		"zero interval":             append([]string{"-interval", "0s"}, ok...),
		"zero timeout":              append([]string{"-publish-timeout", "0s"}, ok...),
		"zero batch":                append([]string{"-batch-size", "0"}, ok...),
		"negative handoff":          append([]string{"-handoff-passes", "-1"}, ok...),
		"unknown flag":              append([]string{"-nope"}, ok...),
		"bad duration":              append([]string{"-interval", "soon"}, ok...),
	} {
		_, err := parseConfig(args, noEnv, io.Discard)
		assert.Error(t, err, name)
	}
	_, err := parseConfig([]string{"-h"}, noEnv, io.Discard)
	assert.ErrorIs(t, err, flag.ErrHelp)
	_, err = parseConfig(ok, noEnv, io.Discard)
	assert.NoError(t, err, "alone: no peer settings and no ID are needed")
}

// brokerStub stores what is published to it.
type brokerStub struct {
	mqv1.UnimplementedQueueServiceServer
	mu       sync.Mutex
	readings []*telemetryv1.Reading
	ids      map[string]int
}

func (b *brokerStub) Publish(_ context.Context, req *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range req.Messages {
		var r telemetryv1.Reading
		if err := proto.Unmarshal(m.Payload, &r); err != nil {
			return nil, err
		}
		b.readings = append(b.readings, &r)
		b.ids[m.Id]++
	}
	return &mqv1.PublishResponse{}, nil
}

func (b *brokerStub) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.readings)
}

func startBrokerStub(t *testing.T) (*brokerStub, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b := &brokerStub{ids: map[string]int{}}
	srv := grpc.NewServer()
	mqv1.RegisterQueueServiceServer(srv, b)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return b, l.Addr().String()
}

func recordingPath(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("../../data/*.csv")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	return files[0]
}

// start runs a streamer until the test ends and returns how to stop it.
func start(t *testing.T, cfg Config) (adminAddr string, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready, done := make(chan string, 1), make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(a string) { ready <- a })
	}()
	select {
	case adminAddr = <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("the streamer stopped early: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("the streamer did not start")
	}
	var once sync.Once
	var result error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case result = <-done:
			case <-time.After(10 * time.Second):
				result = errors.New("the streamer did not stop")
			}
		})
		return result
	}
	t.Cleanup(func() { _ = stop() })
	return adminAddr, stop
}

func baseConfig(t *testing.T, brokerAddr string) Config {
	return Config{
		RecordingPath: recordingPath(t), BrokerAddrs: []string{brokerAddr}, BrokerPort: "9000",
		Interval: time.Hour, BatchSize: 100, PublishTimeout: 5 * time.Second, AdminAddr: "127.0.0.1:0",
	}
}

func TestAloneAStreamerSendsTheWholeRecordingAndStopsCleanly(t *testing.T) {
	broker, addr := startBrokerStub(t)
	admin, stop := start(t, baseConfig(t, addr))

	require.Eventually(t, func() bool { return broker.count() == 2470 }, 10*time.Second, 10*time.Millisecond, "one full pass")
	gpus := map[string]bool{}
	for _, r := range broker.readings {
		gpus[r.GpuUuid] = true
		assert.NotNil(t, r.Timestamp)
		assert.NotEmpty(t, r.Hostname)
	}
	assert.Len(t, gpus, 247)
	for id, n := range broker.ids {
		assert.Equal(t, 1, n, "message ID %s was sent once", id)
	}

	get := func(path string) (int, string) {
		resp, err := http.Get("http://" + admin + path)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	code, _ := get("/readyz")
	assert.Equal(t, http.StatusOK, code)
	_, metrics := get("/metrics")
	assert.Contains(t, metrics, "streamer_readings_sent_total 2470")
	assert.Contains(t, metrics, "streamer_owned_gpus 247")
	assert.Contains(t, metrics, "streamer_recorded_gpus 247")

	assert.NoError(t, stop())
}

func TestTwoStreamersSplitTheRecordingBetweenThem(t *testing.T) {
	broker, addr := startBrokerStub(t)
	var admins []string
	for _, self := range []string{"10.244.0.1", "10.244.0.2"} {
		cfg := baseConfig(t, addr)
		cfg.SelfID, cfg.PeerAddrs = self, []string{"10.244.0.1", "10.244.0.2"}
		admin, _ := start(t, cfg)
		admins = append(admins, admin)
	}
	// Both streamers have finished their first pass, so anything that either
	// would send twice has been sent: no waiting for a duplicate that may not come.
	for _, admin := range admins {
		require.Eventually(t, func() bool {
			resp, err := http.Get("http://" + admin + "/metrics")
			if err != nil {
				return false
			}
			defer func() { _ = resp.Body.Close() }()
			body, _ := io.ReadAll(resp.Body)
			return strings.Contains(string(body), "streamer_pass_duration_seconds_count 1")
		}, 10*time.Second, 10*time.Millisecond, "the first pass of %s", admin)
	}
	assert.Equal(t, 2470, broker.count(), "together they send each reading once")
	for id, n := range broker.ids {
		assert.Equal(t, 1, n, id)
	}
}

func TestRunRefusesToStartWithAMissingOrBrokenRecording(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{RecordingPath: filepath.Join(t.TempDir(), "missing.csv"), BrokerAddrs: []string{"a:1"}, Interval: time.Second, BatchSize: 1, PublishTimeout: time.Second, AdminAddr: "127.0.0.1:0"}
	err := run(context.Background(), cfg, logger, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "open recording")

	cfg.RecordingPath = filepath.Join("..", "..", "Makefile") // not a recording
	err = run(context.Background(), cfg, logger, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "load recording")
}

func TestRunReportsAnAddressThatIsInUse(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	cfg := baseConfig(t, "127.0.0.1:1")
	cfg.AdminAddr = l.Addr().String()
	err = run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "listen on")
}

func TestPeerFinderUsesTheFixedListFirstThenDNSThenAlone(t *testing.T) {
	ids := func(c Config) []string {
		peers, err := peerFinder(c).Peers(context.Background())
		require.NoError(t, err)
		return peers
	}
	assert.Equal(t, []string{aloneID}, ids(Config{}))
	assert.Equal(t, []string{"a", "b"}, ids(Config{PeerAddrs: []string{"b", "a"}, PeerDNS: "ignored"}))
}
