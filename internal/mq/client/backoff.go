package client

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v5"
	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

// newBackoff returns an exponential backoff that doubles from minWait up to maxWait,
// with 50% random jitter either way so that clients which failed together do
// not retry together. Waits can therefore reach 1.5 times maxWait.
func newBackoff(minWait, maxWait time.Duration) *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval, b.MaxInterval, b.Multiplier = minWait, maxWait, 2
	b.Reset()
	return b
}

// pause sleeps for the next interval of b. It returns early with an error if
// ctx ends or stop closes.
func pause(ctx context.Context, stop <-chan struct{}, b backoff.BackOff) error {
	return sleep(ctx, stop, b.NextBackOff())
}

// sleep waits for d, or until ctx ends or stop closes (stop may be nil).
func sleep(ctx context.Context, stop <-chan struct{}, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return ErrClosed
	}
}

// dial creates a connection that does not block. It pings idle connections so
// that a dead broker is noticed, and reconnects quickly: gRPC's default
// reconnect delay of up to two minutes would keep a restarted broker unused.
func dial(addr string, extra []grpc.DialOption) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time: keepaliveInterval, Timeout: keepaliveTimeout, PermitWithoutStream: true,
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: grpcbackoff.Config{
				BaseDelay: connectBackoffBase, Multiplier: 1.6, Jitter: 0.2, MaxDelay: connectBackoffMax,
			},
			MinConnectTimeout: 5 * time.Second,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxCallBytes), grpc.MaxCallSendMsgSize(maxCallBytes)),
	}
	return grpc.NewClient(addr, append(opts, extra...)...)
}
