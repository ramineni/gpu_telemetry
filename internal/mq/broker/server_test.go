package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	"gputelemetry/internal/mq/wal"
	mqv1 "gputelemetry/proto/mq/v1"
)

// startServer serves a real queue over an in-memory connection.
func startServer(t *testing.T, mainLog wal.Options) (mqv1.QueueServiceClient, *Queue) {
	t.Helper()
	dir := t.TempDir()
	if mainLog.Dir == "" {
		mainLog = walOptions(filepath.Join(dir, "main"), 1<<20, 1<<30)
	}
	main, err := wal.Open(mainLog)
	if err != nil {
		t.Fatal(err)
	}
	dead, err := wal.Open(walOptions(filepath.Join(dir, "dead"), 1<<20, 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	q, err := New(Options{Log: main, DeadLetter: dead, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	mqv1.RegisterQueueServiceServer(srv, NewServer(q))
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		q.Close()
		_ = main.Close()
		_ = dead.Close()
	})
	return mqv1.NewQueueServiceClient(conn), q
}

func msgs(ids ...string) []*mqv1.Message {
	out := make([]*mqv1.Message, len(ids))
	for i, id := range ids {
		out[i] = &mqv1.Message{Id: id, Payload: []byte("payload-" + id)}
	}
	return out
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (%v), want %v", got, err, want)
	}
}

func TestServerRoundTrip(t *testing.T) {
	c, _ := startServer(t, wal.Options{})
	ctx := context.Background()

	pub, err := c.Publish(ctx, &mqv1.PublishRequest{Messages: msgs("a", "b")})
	if err != nil || pub.FirstOffset != 0 {
		t.Fatalf("Publish = %v, %v", pub, err)
	}
	pub, err = c.Publish(ctx, &mqv1.PublishRequest{Messages: msgs("c")})
	if err != nil || pub.FirstOffset != 2 {
		t.Fatalf("second Publish = %v, %v; want first offset 2", pub, err)
	}

	got, err := c.Fetch(ctx, &mqv1.FetchRequest{MaxMessages: 2})
	if err != nil || len(got.Deliveries) != 2 || got.LogId == "" {
		t.Fatalf("Fetch = %v, %v", got, err)
	}
	if got.LeaseTtl.AsDuration() != 30*time.Second {
		t.Errorf("lease_ttl = %v, want the broker's 30s", got.LeaseTtl.AsDuration())
	}
	d := got.Deliveries[1]
	if d.Offset != 1 || d.Attempt != 1 || d.Message.Id != "b" || string(d.Message.Payload) != "payload-b" {
		t.Errorf("delivery = %v", d)
	}

	ack, err := c.Ack(ctx, &mqv1.AckRequest{LogId: got.LogId, Offsets: []uint64{0, 1}})
	if err != nil || ack.Acked != 2 {
		t.Fatalf("Ack = %v, %v", ack, err)
	}
	rest, err := c.Fetch(ctx, &mqv1.FetchRequest{}) // zero means defaults
	if err != nil || len(rest.Deliveries) != 1 || rest.Deliveries[0].Message.Id != "c" {
		t.Fatalf("Fetch of the rest = %v, %v", rest, err)
	}
	empty, err := c.Fetch(ctx, &mqv1.FetchRequest{})
	if err != nil || len(empty.Deliveries) != 0 {
		t.Fatalf("Fetch with nothing left = %v, %v; want empty and no error", empty, err)
	}
}

func TestServerFetchWaitsForPublish(t *testing.T) {
	c, _ := startServer(t, wal.Options{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = c.Publish(context.Background(), &mqv1.PublishRequest{Messages: msgs("late")})
	}()
	start := time.Now()
	got, err := c.Fetch(context.Background(), &mqv1.FetchRequest{MaxWait: durationpb.New(10 * time.Second)})
	if err != nil || len(got.Deliveries) != 1 {
		t.Fatalf("Fetch = %v, %v", got, err)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("Fetch did not return when the message arrived")
	}
}

func TestServerErrorCodes(t *testing.T) {
	ctx := context.Background()
	c, q := startServer(t, wal.Options{})

	_, err := c.Publish(ctx, &mqv1.PublishRequest{})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.Publish(ctx, &mqv1.PublishRequest{Messages: []*mqv1.Message{nil}}) // no ID
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.Ack(ctx, &mqv1.AckRequest{LogId: "someone-else", Offsets: []uint64{0}})
	wantCode(t, err, codes.FailedPrecondition)

	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = c.Fetch(short, &mqv1.FetchRequest{MaxWait: durationpb.New(10 * time.Second)})
	wantCode(t, err, codes.DeadlineExceeded)

	q.Close()
	_, err = c.Publish(ctx, &mqv1.PublishRequest{Messages: msgs("a")})
	wantCode(t, err, codes.Unavailable)
	_, err = c.Fetch(ctx, &mqv1.FetchRequest{})
	wantCode(t, err, codes.Unavailable)
	_, err = c.Ack(ctx, &mqv1.AckRequest{LogId: q.LogID()})
	wantCode(t, err, codes.Unavailable)
}

func TestServerReportsFullDisk(t *testing.T) {
	c, _ := startServer(t, walOptions(filepath.Join(t.TempDir(), "small"), 100, 200))
	big := []*mqv1.Message{{Id: "a", Payload: make([]byte, 70)}}
	for range 2 {
		if _, err := c.Publish(context.Background(), &mqv1.PublishRequest{Messages: big}); err != nil {
			t.Fatal(err)
		}
	}
	_, err := c.Publish(context.Background(), &mqv1.PublishRequest{Messages: big})
	wantCode(t, err, codes.ResourceExhausted)
	// A batch that can never fit is the caller's mistake, not a full disk.
	huge := []*mqv1.Message{{Id: "a", Payload: make([]byte, 200)}}
	_, err = c.Publish(context.Background(), &mqv1.PublishRequest{Messages: huge})
	wantCode(t, err, codes.InvalidArgument)
}

func TestToStatus(t *testing.T) {
	s := &Server{q: &Queue{lg: quiet}}
	for _, tc := range []struct {
		err  error
		want codes.Code
	}{
		{ErrInvalid, codes.InvalidArgument},
		{fmt.Errorf("wrapped: %w", ErrInvalid), codes.InvalidArgument},
		{wal.ErrTooLarge, codes.InvalidArgument},
		{wal.ErrFull, codes.ResourceExhausted},
		{ErrBusy, codes.ResourceExhausted},
		{ErrClosed, codes.Unavailable},
		{wal.ErrClosed, codes.Unavailable},
		{fmt.Errorf("%w: disk error", wal.ErrFailed), codes.Unavailable},
		{ErrWrongLog, codes.FailedPrecondition},
		{context.Canceled, codes.Canceled},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
		{errors.New("something unexpected"), codes.Internal},
	} {
		if got := status.Code(s.toStatus(tc.err)); got != tc.want {
			t.Errorf("toStatus(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
	// Details of unexpected errors must not reach the client.
	if msg := status.Convert(s.toStatus(errors.New("secret path /data/x"))).Message(); msg != "internal error" {
		t.Errorf("client saw %q", msg)
	}
}
