package streamer

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeIDMakesTheSameAddressCompareEqual(t *testing.T) {
	for in, want := range map[string]string{
		"10.244.1.5":      "10.244.1.5",
		"2001:DB8::0001":  "2001:db8::1",
		"::ffff:10.0.0.1": "10.0.0.1",
		"pod-a":           "pod-a",
		"":                "",
	} {
		assert.Equal(t, want, NormalizeID(in), in)
	}
}

func TestStaticPeersAreSortedAndWithoutRepeats(t *testing.T) {
	got, err := StaticPeers("10.0.0.2", "10.0.0.1", "10.0.0.2").Peers(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, got)
}

func TestDNSPeers(t *testing.T) {
	d := &dnsPeers{host: "streamer-peers", lookup: func(_ context.Context, host string) ([]string, error) {
		assert.Equal(t, "streamer-peers", host)
		return []string{"10.0.0.3", "10.0.0.1", "::ffff:10.0.0.3"}, nil
	}}
	got, err := d.Peers(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1", "10.0.0.3"}, got)

	// A dual-stack Service lists each pod twice. Counting both would make every
	// pod two streamers, and each would take a different share of the GPUs.
	d.lookup = func(context.Context, string) ([]string, error) {
		return []string{"fd00::3", "10.0.0.3", "fd00::1", "10.0.0.1"}, nil
	}
	got, err = d.Peers(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1", "10.0.0.3"}, got, "one address per pod")

	cause := errors.New("no such host")
	d.lookup = func(context.Context, string) ([]string, error) { return nil, cause }
	_, err = d.Peers(context.Background())
	require.ErrorIs(t, err, cause)
	assert.Contains(t, err.Error(), "streamer-peers", "the error says what was looked up")
}
