package streamer

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"slices"

	"gputelemetry/internal/mq/client"
)

// PeerFinder reports the IDs of the streamers that are running now, this one
// included. A streamer's ID is its pod IP, so that it is unique among the live
// pods without any coordination: a replacement pod simply has a new one.
type PeerFinder interface {
	Peers(ctx context.Context) ([]string, error)
}

// NormalizeID writes an IP address in its canonical form, so that the same
// address from DNS and from the pod's environment compares equal, whether it
// is written in lower or upper case or as an IPv4 address inside an IPv6 one.
// Anything that is not an IP address is returned as it is.
func NormalizeID(id string) string {
	if a, err := netip.ParseAddr(id); err == nil {
		return a.Unmap().String()
	}
	return id
}

// StaticPeers returns a PeerFinder for a fixed list, for local runs and tests.
func StaticPeers(ids ...string) PeerFinder { return staticPeers(ids) }

type staticPeers []string

func (s staticPeers) Peers(context.Context) ([]string, error) { return sortedIDs(s), nil }

// DNSPeers returns a PeerFinder that looks up host. In Kubernetes, host is the
// streamers' headless Service, which has one address for each pod that is ready.
// A new pod becomes ready as soon as it has loaded the recording, so it appears
// in the list on its own and does not wait for the list to include it.
func DNSPeers(host string) PeerFinder {
	return &dnsPeers{host: host, lookup: net.DefaultResolver.LookupHost}
}

type dnsPeers struct {
	host   string
	lookup func(ctx context.Context, host string) ([]string, error)
}

func (d *dnsPeers) Peers(ctx context.Context) ([]string, error) {
	addrs, err := d.lookup(ctx, d.host)
	if err != nil {
		return nil, fmt.Errorf("look up %s: %w", d.host, err)
	}
	return sortedIDs(client.PreferIPv4(addrs)), nil
}

// sortedIDs returns the IDs normalised, in order and without repeats, so that
// two lists of the same streamers compare equal.
func sortedIDs(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = NormalizeID(id)
	}
	slices.Sort(out)
	return slices.Compact(out)
}
