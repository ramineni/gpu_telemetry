package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	mqv1 "gputelemetry/proto/mq/v1"
)

func noEnv(string) string { return "" }

func TestParseConfigDefaults(t *testing.T) {
	c, err := parseConfig([]string{"-data-dir", "/data"}, noEnv, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.GRPCAddr != ":9000" || c.AdminAddr != ":9100" || c.MaxBytes != 1<<30 || c.SegmentBytes != 16<<20 ||
		c.LeaseTTL != 30*time.Second || c.MaxAttempts != 10 || c.MaxLeased != 50_000 || c.MaxInflight != 64 || c.MaxFetchWait != 20*time.Second {
		t.Errorf("defaults = %+v", c)
	}
}

func TestParseConfigEnvironmentAndFlags(t *testing.T) {
	env := map[string]string{
		"MQ_BROKER_DATA_DIR":     "/from-env",
		"MQ_BROKER_LEASE_TTL":    "45s",
		"MQ_BROKER_MAX_ATTEMPTS": "3",
	}
	c, err := parseConfig([]string{"-max-attempts", "7"}, func(k string) string { return env[k] }, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.DataDir != "/from-env" || c.LeaseTTL != 45*time.Second {
		t.Errorf("environment was not applied: %+v", c)
	}
	if c.MaxAttempts != 7 {
		t.Errorf("MaxAttempts = %d, want 7: a flag must override the environment", c.MaxAttempts)
	}
}

// failedLog is a log whose disk has failed, or has not yet.
type failedLog chan struct{}

func (f failedLog) Failed() <-chan struct{} { return f }

// The broker leaves the Service when it cannot take work. A failed dead-letter
// log counts: the broker is about to exit and restart, and until then it must
// not be sent more.
func TestReadinessFollowsShutdownAndBothLogs(t *testing.T) {
	tests := map[string]struct {
		shuttingDown bool
		recovering   bool // the logs are not open yet
		mainFailed   bool
		deadFailed   bool
		want         string // part of the error, or "" for ready
	}{
		"healthy":                {},
		"recovering":             {recovering: true, want: "recovering"},
		"shutting down":          {shuttingDown: true, want: "shutting down"},
		"message log failed":     {mainFailed: true, want: "message log"},
		"dead-letter log failed": {deadFailed: true, want: "dead-letter log"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			mainLog, deadLog := make(failedLog), make(failedLog)
			if tc.mainFailed {
				close(mainLog)
			}
			if tc.deadFailed {
				close(deadLog)
			}
			var shuttingDown atomic.Bool
			shuttingDown.Store(tc.shuttingDown)
			var logs atomic.Pointer[logPair]
			if !tc.recovering {
				logs.Store(&logPair{main: mainLog, dead: deadLog})
			}
			err := readiness(&shuttingDown, &logs)()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("readiness = %v, want ready", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("readiness = %v, want an error mentioning %q", err, tc.want)
			}
		})
	}
}

func TestParseConfigErrors(t *testing.T) {
	ok := []string{"-data-dir", "/d"}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
	}{
		"no data dir":          {args: nil},
		"unknown flag":         {args: append([]string{"-nope"}, ok...)},
		"bad number":           {args: append([]string{"-max-leased", "many"}, ok...)},
		"bad environment":      {args: ok, env: map[string]string{"MQ_BROKER_LEASE_TTL": "soon"}},
		"zero attempts":        {args: append([]string{"-max-attempts", "0"}, ok...)},
		"zero leased":          {args: append([]string{"-max-leased", "0"}, ok...)},
		"zero in-flight":       {args: append([]string{"-max-inflight-publishes", "0"}, ok...)},
		"negative lease":       {args: append([]string{"-lease-ttl", "-1s"}, ok...)},
		"no disk":              {args: append([]string{"-max-bytes", "0"}, ok...)},
		"dead log too small":   {args: append([]string{"-dead-max-bytes", "1000"}, ok...)},
		"zero shutdown window": {args: append([]string{"-shutdown-timeout", "0s"}, ok...)},
	} {
		if _, err := parseConfig(tc.args, func(k string) string { return tc.env[k] }, io.Discard); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := parseConfig([]string{"-h"}, noEnv, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("-h returned %v, want flag.ErrHelp", err)
	}
}

func testConfig(t *testing.T, dir string, extra ...string) Config {
	t.Helper()
	args := append([]string{"-data-dir", dir, "-grpc-addr", "127.0.0.1:0", "-admin-addr", "127.0.0.1:0"}, extra...)
	c, err := parseConfig(args, noEnv, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type instance struct {
	grpcAddr, adminAddr string
	cancel              context.CancelFunc
	done                chan error
}

func start(t *testing.T, cfg Config) *instance {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	in := &instance{cancel: cancel, done: make(chan error, 1)}
	ready := make(chan struct{})
	go func() {
		in.done <- run(ctx, cfg, slog.New(slog.DiscardHandler), func(g, a string) {
			in.grpcAddr, in.adminAddr = g, a
			close(ready)
		})
	}()
	select {
	case <-ready:
	case err := <-in.done:
		t.Fatalf("broker exited at startup: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("broker did not become ready")
	}
	t.Cleanup(cancel)
	return in
}

// stop shuts the broker down and returns what run returned.
func (in *instance) stop(t *testing.T) error {
	t.Helper()
	in.cancel()
	select {
	case err := <-in.done:
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("broker did not shut down")
		return nil
	}
}

func (in *instance) client(t *testing.T) mqv1.QueueServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(in.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return mqv1.NewQueueServiceClient(conn)
}

func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func ids(ds []*mqv1.Delivery) []string {
	var out []string
	for _, d := range ds {
		out = append(out, d.Message.Id)
	}
	return out
}

// waitForMetric waits until the admin address serves a /metrics line that
// contains want.
func waitForMetric(t *testing.T, adminAddr, want string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, body := httpGet(t, "http://"+adminAddr+"/metrics"); strings.Contains(body, want) {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("/metrics never showed %q", want)
		case <-tick.C:
		}
	}
}

// The whole broker over real sockets, including a restart on the same disk.
func TestBrokerServesSurvivesRestartAndShutsDownCleanly(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	b := start(t, testConfig(t, dir))
	c := b.client(t)
	if code, _ := httpGet(t, "http://"+b.adminAddr+"/readyz"); code != 200 {
		t.Fatalf("/readyz = %d, want 200", code)
	}
	_, err := c.Publish(ctx, &mqv1.PublishRequest{Messages: []*mqv1.Message{
		{Id: "a", Payload: []byte("1")}, {Id: "b", Payload: []byte("2")}, {Id: "c", Payload: []byte("3")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Fetch(ctx, &mqv1.FetchRequest{MaxMessages: 3})
	if err != nil || len(got.Deliveries) != 3 {
		t.Fatalf("Fetch = %v, %v", got, err)
	}
	logID := got.LogId
	if ack, err := c.Ack(ctx, &mqv1.AckRequest{LogId: logID, Offsets: []uint64{got.Deliveries[1].Offset}}); err != nil || ack.Acked != 1 {
		t.Fatalf("Ack = %v, %v", ack, err)
	}
	_, err = c.Ack(ctx, &mqv1.AckRequest{LogId: "other", Offsets: []uint64{0}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Ack with the wrong log ID = %v, want FailedPrecondition", err)
	}
	if code, body := httpGet(t, "http://"+b.adminAddr+"/metrics"); code != 200 ||
		!strings.Contains(body, "mq_broker_published_messages_total 3") ||
		!strings.Contains(body, `grpc_server_handled_total{grpc_code="OK",grpc_method="Publish",grpc_service="mq.v1.QueueService",grpc_type="unary"} 1`) {
		t.Errorf("/metrics = %d, lacks the queue and call counters", code)
	}
	if err := b.stop(t); err != nil {
		t.Fatalf("shutdown returned %v", err)
	}

	// Same disk, new process: the unacknowledged messages are back, with the
	// same log ID, and none of the old leases remain.
	b = start(t, testConfig(t, dir))
	c = b.client(t)
	got, err = c.Fetch(ctx, &mqv1.FetchRequest{MaxMessages: 10})
	if err != nil {
		t.Fatal(err)
	}
	if got.LogId != logID {
		t.Errorf("log ID changed across a restart: %s -> %s", logID, got.LogId)
	}
	if want := []string{"a", "c"}; strings.Join(ids(got.Deliveries), ",") != strings.Join(want, ",") {
		t.Fatalf("after restart got %v, want %v", ids(got.Deliveries), want)
	}
	if got.Deliveries[0].Attempt != 1 {
		t.Errorf("attempt = %d, want 1 after a restart", got.Deliveries[0].Attempt)
	}
	var offs []uint64
	for _, d := range got.Deliveries {
		offs = append(offs, d.Offset)
	}
	if _, err := c.Ack(ctx, &mqv1.AckRequest{LogId: got.LogId, Offsets: offs}); err != nil {
		t.Fatal(err)
	}

	// A fetch that is waiting must not hold up shutdown.
	waiting := make(chan error, 1)
	go func() {
		_, err := c.Fetch(ctx, &mqv1.FetchRequest{MaxWait: durationpb.New(20 * time.Second)})
		waiting <- err
	}()
	// Shut down only once the broker has started that second Fetch, so the test
	// really has a fetch waiting. The first Fetch above is the first one counted.
	waitForMetric(t, b.adminAddr,
		`grpc_server_started_total{grpc_method="Fetch",grpc_service="mq.v1.QueueService",grpc_type="unary"} 2`)
	start := time.Now()
	if err := b.stop(t); err != nil {
		t.Fatalf("shutdown returned %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("shutdown took %v with a fetch waiting", took)
	}
	if err := <-waiting; status.Code(err) != codes.Unavailable {
		t.Errorf("the waiting fetch ended with %v, want Unavailable", err)
	}
	if resp, err := http.Get("http://" + b.adminAddr + "/healthz"); err == nil {
		_ = resp.Body.Close()
		t.Error("admin server still answering after shutdown")
	}
}

func TestRunReportsStartupFailures(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), testConfig(t, file), logger, nil); err == nil || !strings.Contains(err.Error(), "message log") {
		t.Errorf("data dir that is a file: err = %v", err)
	}

	first := start(t, testConfig(t, t.TempDir()))
	taken := testConfig(t, t.TempDir(), "-grpc-addr", first.grpcAddr)
	if err := run(context.Background(), taken, logger, nil); err == nil || !strings.Contains(err.Error(), "listen") {
		t.Errorf("gRPC port in use: err = %v", err)
	}
	taken = testConfig(t, t.TempDir(), "-admin-addr", first.adminAddr)
	if err := run(context.Background(), taken, logger, nil); err == nil || !strings.Contains(err.Error(), "listen") {
		t.Errorf("admin port in use: err = %v", err)
	}

	// Two brokers must never share a disk.
	same := testConfig(t, t.TempDir())
	one := start(t, same)
	if err := run(context.Background(), same, logger, nil); err == nil {
		t.Error("a second broker opened the same data directory")
	}
	if err := one.stop(t); err != nil {
		t.Error(err)
	}
}
