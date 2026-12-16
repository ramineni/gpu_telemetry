package observability

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewLogger(t *testing.T) {
	var buf bytes.Buffer
	l, err := NewLogger(&buf, "warn", "json")
	if err != nil {
		t.Fatal(err)
	}
	l.Info("hidden")
	l.Warn("shown", "k", "v")
	if out := buf.String(); strings.Contains(out, "hidden") || !strings.Contains(out, `"msg":"shown"`) || !strings.Contains(out, `"k":"v"`) {
		t.Errorf("output = %q", out)
	}

	buf.Reset()
	if l, err = NewLogger(&buf, "info", "text"); err != nil {
		t.Fatal(err)
	}
	l.Info("hello")
	if !strings.Contains(buf.String(), "msg=hello") {
		t.Errorf("text output = %q", buf.String())
	}

	if _, err := NewLogger(io.Discard, "loud", "json"); err == nil {
		t.Error("invalid level accepted")
	}
	if _, err := NewLogger(io.Discard, "info", "xml"); err == nil {
		t.Error("invalid format accepted")
	}
}

// counter returns the value of the counter with the given name and labels.
func counter(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	metric:
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if want, ok := labels[l.GetName()]; ok && want != l.GetValue() {
					continue metric
				}
			}
			if f.GetType().String() == "HISTOGRAM" {
				return float64(m.GetHistogram().GetSampleCount())
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func TestUnaryInterceptor(t *testing.T) {
	reg := prometheus.NewRegistry()
	var logs bytes.Buffer
	log, _ := NewLogger(&logs, "debug", "json")
	call := NewGRPCMetrics(reg, "test").UnaryInterceptor(log)
	info := &grpc.UnaryServerInfo{FullMethod: "/mq.v1.QueueService/Fetch"}
	invoke := func(h grpc.UnaryHandler) (any, error) { return call(context.Background(), nil, info, h) }

	if resp, err := invoke(func(context.Context, any) (any, error) { return "result", nil }); err != nil || resp != "result" {
		t.Fatalf("success path returned %v, %v", resp, err)
	}
	invoke(func(context.Context, any) (any, error) { return nil, status.Error(codes.InvalidArgument, "bad") })
	invoke(func(context.Context, any) (any, error) { return nil, status.Error(codes.Unavailable, "down") })
	invoke(func(context.Context, any) (any, error) { return nil, status.Error(codes.Internal, "oops") })
	_, err := invoke(func(context.Context, any) (any, error) { panic("boom") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("panic became %v, want Internal", err)
	}

	for code, want := range map[string]float64{"OK": 1, "InvalidArgument": 1, "Unavailable": 1, "Internal": 2} {
		got := counter(t, reg, "test_grpc_requests_total", map[string]string{"method": info.FullMethod, "code": code})
		if got != want {
			t.Errorf("requests with code %s = %v, want %v", code, got, want)
		}
	}
	if got := counter(t, reg, "test_grpc_request_duration_seconds", nil); got != 5 {
		t.Errorf("timed %v calls, want 5", got)
	}
	out := logs.String()
	if strings.Contains(out, "bad") || strings.Contains(out, `"result"`) {
		t.Errorf("routine outcomes were logged: %s", out)
	}
	for _, want := range []string{`"level":"WARN"`, `"msg":"call failed"`, `"panic":"boom"`, `"stack"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
}

func TestAdminHandler(t *testing.T) {
	reg := NewRegistry()
	var notReady error
	srv := httptest.NewServer(AdminHandler(reg, func() error { return notReady }))
	defer srv.Close()
	get := func(path string) (int, string) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if code, _ := get("/healthz"); code != 200 {
		t.Errorf("/healthz = %d, want 200", code)
	}
	if code, _ := get("/readyz"); code != 200 {
		t.Errorf("/readyz = %d, want 200", code)
	}
	notReady = errors.New("disk failure")
	if code, body := get("/readyz"); code != 503 || !strings.Contains(body, "disk failure") {
		t.Errorf("/readyz when unready = %d %q, want 503 with the reason", code, body)
	}
	if code, body := get("/healthz"); code != 200 {
		t.Errorf("/healthz while unready = %d %q: liveness must not depend on readiness", code, body)
	}
	if code, body := get("/metrics"); code != 200 || !strings.Contains(body, "go_goroutines") {
		t.Errorf("/metrics = %d, missing runtime metrics", code)
	}
}

func TestServeAdmin(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ServeAdmin(ctx, l, AdminHandler(NewRegistry(), func() error { return nil })) }()
	resp, err := http.Get("http://" + l.Addr().String() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("clean shutdown returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeAdmin did not stop")
	}

	// A listener that fails is reported, not swallowed.
	bad, _ := net.Listen("tcp", "127.0.0.1:0")
	bad.Close()
	if err := ServeAdmin(context.Background(), bad, http.NewServeMux()); err == nil {
		t.Error("serving on a closed listener returned nil")
	}
}
