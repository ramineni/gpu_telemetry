package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
)

// Resolver reports the address (host:port) of every broker. It is asked again
// every few seconds, so brokers can come and go.
type Resolver interface {
	Addresses(ctx context.Context) ([]string, error)
}

// Static returns a Resolver for a fixed list of brokers.
func Static(addrs ...string) Resolver { return staticResolver(addrs) }

type staticResolver []string

func (s staticResolver) Addresses(context.Context) ([]string, error) {
	return slices.Clone(s), nil
}

// DNS returns a Resolver that looks up host and pairs each address with port.
// In Kubernetes, host is the broker's headless Service, which has one address
// for every ready broker pod.
func DNS(host, port string) Resolver {
	return &dnsResolver{host: host, port: port, lookup: net.DefaultResolver.LookupHost}
}

type dnsResolver struct {
	host, port string
	lookup     func(ctx context.Context, host string) ([]string, error)
}

// PreferIPv4 returns the IPv4 addresses of ips if there are any, and ips
// unchanged otherwise. On a dual-stack cluster a headless Service lists every
// pod twice, once for each address family, and a client would count each pod
// as two (two connections to a broker, two entries in the list of streamers).
// A cluster with IPv6 only has no IPv4 addresses, and keeps all of them.
func PreferIPv4(ips []string) []string {
	v4 := make([]string, 0, len(ips))
	for _, s := range ips {
		if ip := net.ParseIP(s); ip != nil && ip.To4() != nil {
			v4 = append(v4, s)
		}
	}
	if len(v4) == 0 {
		return ips
	}
	return v4
}

func (d *dnsResolver) Addresses(ctx context.Context) ([]string, error) {
	ips, err := d.lookup(ctx, d.host)
	if err != nil {
		return nil, fmt.Errorf("look up %s: %w", d.host, err)
	}
	ips = PreferIPv4(ips)
	addrs := make([]string, 0, len(ips))
	for _, ip := range ips {
		addrs = append(addrs, net.JoinHostPort(ip, d.port))
	}
	sort.Strings(addrs)
	return slices.Compact(addrs), nil
}

var errNoBrokers = errors.New("resolver returned no brokers")

// lookup asks r for the brokers. An empty answer counts as a failure: callers
// keep the last known list instead, so a DNS hiccup cannot make a healthy
// client believe every broker is gone.
func lookup(ctx context.Context, r Resolver) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, resolveTimeout)
	defer cancel()
	addrs, err := r.Addresses(ctx)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, errNoBrokers
	}
	return addrs, nil
}
