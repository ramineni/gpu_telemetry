package api

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestServeLetsARequestInProgressFinishWhenShutdownIsAsked(t *testing.T) {
	l := listen(t)
	started, release := make(chan struct{}), make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		_, _ = io.WriteString(w, "done")
	})
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, l, h, 5*time.Second) }()

	body := make(chan string, 1)
	go func() {
		resp, err := http.Get("http://" + l.Addr().String())
		if err != nil {
			body <- err.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		body <- string(b)
	}()
	<-started
	stop() // shutdown is asked while the request is being served
	select {
	case err := <-served:
		t.Fatalf("Serve returned while a request was in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	assert.Equal(t, "done", <-body, "the request finished")
	assert.NoError(t, <-served, "a clean shutdown is not an error")
}

func TestServeGivesUpOnARequestThatOutlastsTheGrace(t *testing.T) {
	l := listen(t)
	started := make(chan struct{})
	h := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	})
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, l, h, 50*time.Millisecond) }()
	go func() {
		if resp, err := http.Get("http://" + l.Addr().String()); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-started
	stop()
	assert.ErrorIs(t, <-served, context.DeadlineExceeded)
}

func TestServeReportsAListenerThatFails(t *testing.T) {
	l := listen(t)
	require.NoError(t, l.Close())
	assert.Error(t, Serve(context.Background(), l, http.NotFoundHandler(), time.Second))
}

func TestInstrumentedResponsesStillSupportFlushing(t *testing.T) {
	// http.ResponseController reaches the real writer through Unwrap.
	rec := httptest.NewRecorder()
	h := (*Metrics)(nil).instrument(slog.New(slog.DiscardHandler), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, http.NewResponseController(w).Flush())
	}))
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.True(t, rec.Flushed)
}
