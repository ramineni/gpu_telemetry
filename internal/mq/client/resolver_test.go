package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestStaticResolver(t *testing.T) {
	r := Static("a:1", "b:2")
	got, err := r.Addresses(context.Background())
	if err != nil || !slices.Equal(got, []string{"a:1", "b:2"}) {
		t.Fatalf("Addresses = %v, %v", got, err)
	}
	got[0] = "changed"
	if again, _ := r.Addresses(context.Background()); again[0] != "a:1" {
		t.Error("callers can change the resolver's list")
	}
}

func TestDNSResolver(t *testing.T) {
	r := &dnsResolver{host: "brokers", port: "9000", lookup: func(_ context.Context, host string) ([]string, error) {
		if host != "brokers" {
			t.Errorf("looked up %q", host)
		}
		return []string{"10.0.0.2", "10.0.0.1", "10.0.0.2"}, nil
	}}
	got, err := r.Addresses(context.Background())
	want := []string{"10.0.0.1:9000", "10.0.0.2:9000"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("Addresses = %v, %v; want %v sorted without repeats", got, err, want)
	}

	r.lookup = func(context.Context, string) ([]string, error) { return nil, errTest }
	if _, err := r.Addresses(context.Background()); !errors.Is(err, errTest) {
		t.Errorf("lookup failure = %v, want it wrapped", err)
	}
	if DNS("localhost", "1") == nil {
		t.Error("DNS returned nil")
	}
}

// On a dual-stack cluster a headless Service lists each pod once for each
// address family. Using both would open two connections to every broker.
func TestDNSResolverUsesOneAddressFamilyPerPod(t *testing.T) {
	tests := map[string]struct {
		answer []string
		want   []string
	}{
		"dual stack":          {answer: []string{"fd00::1", "10.0.0.1", "fd00::2", "10.0.0.2"}, want: []string{"10.0.0.1:9000", "10.0.0.2:9000"}},
		"IPv4 only":           {answer: []string{"10.0.0.1"}, want: []string{"10.0.0.1:9000"}},
		"IPv6 only":           {answer: []string{"fd00::2", "fd00::1"}, want: []string{"[fd00::1]:9000", "[fd00::2]:9000"}},
		"IPv4-mapped is IPv4": {answer: []string{"::ffff:10.0.0.1", "fd00::1"}, want: []string{"[::ffff:10.0.0.1]:9000"}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			r := &dnsResolver{host: "brokers", port: "9000", lookup: func(context.Context, string) ([]string, error) { return tc.answer, nil }}
			got, err := r.Addresses(context.Background())
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("Addresses = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestLookupTreatsNothingAsAFailure(t *testing.T) {
	r := &fakeResolver{}
	if _, err := lookup(context.Background(), r); !errors.Is(err, errNoBrokers) {
		t.Errorf("empty answer = %v, want errNoBrokers", err)
	}
	r.set(errTest)
	if _, err := lookup(context.Background(), r); !errors.Is(err, errTest) {
		t.Errorf("failed answer = %v, want the error", err)
	}
	r.set(nil, "a:1")
	if got, err := lookup(context.Background(), r); err != nil || len(got) != 1 {
		t.Errorf("good answer = %v, %v", got, err)
	}
}

// The doubling and jitter are the library's job. This checks our settings.
func TestBackoff(t *testing.T) {
	const lo, hi = 10 * time.Millisecond, 80 * time.Millisecond
	within := func(what string, d, interval time.Duration) {
		t.Helper()
		if d < interval/2 || d > interval*3/2+1 { // the library rounds up by 1 ns
			t.Errorf("%s = %v, want %v give or take half", what, d, interval)
		}
	}
	b := newBackoff(lo, hi)
	for i, interval := range []time.Duration{lo, 2 * lo, 4 * lo, hi, hi, hi} {
		within(fmt.Sprintf("wait %d", i+1), b.NextBackOff(), interval)
	}
	b.Reset()
	within("first wait after a reset", b.NextBackOff(), lo)
}

func TestPauseStopsEarly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pause(ctx, nil, newBackoff(time.Hour, time.Hour)); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled pause = %v", err)
	}
	stop := make(chan struct{})
	close(stop)
	if err := pause(context.Background(), stop, newBackoff(time.Hour, time.Hour)); !errors.Is(err, ErrClosed) {
		t.Errorf("stopped pause = %v", err)
	}
	if err := pause(context.Background(), nil, newBackoff(time.Millisecond, time.Millisecond)); err != nil {
		t.Errorf("uninterrupted pause = %v", err)
	}
}
