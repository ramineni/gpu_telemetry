package main

import (
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"gputelemetry/internal/config"
)

// Config holds the streamer's settings. Each is a flag, and can also be set
// with an environment variable named STREAMER_ plus the flag name in capitals
// with underscores, for example STREAMER_SELF_ID. A flag overrides the
// variable.
type Config struct {
	RecordingPath  string
	SelfID         string   // this streamer's ID in the peer list: its pod IP
	PeerDNS        string   // headless Service that lists the running streamers (Kubernetes)
	PeerAddrs      []string // fixed list of streamer IDs (local runs); used instead of PeerDNS
	BrokerDNS      string   // headless Service that lists the brokers (Kubernetes)
	BrokerPort     string
	BrokerAddrs    []string // fixed broker list (local runs); used instead of BrokerDNS
	Interval       time.Duration
	BatchSize      int
	HandoffPasses  int
	PublishTimeout time.Duration
	AdminAddr      string
	LogLevel       string
	LogFormat      string
}

// aloneID is the ID of a streamer that was told nothing about other streamers.
const aloneID = "alone"

func parseConfig(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	var c Config
	var peers, brokers string
	fs := flag.NewFlagSet("streamer", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&c.RecordingPath, "recording", "", "CSV file of recorded GPU readings to replay (required)")
	fs.StringVar(&c.SelfID, "self-id", "", "this streamer's ID in the peer list: its pod IP (set it from the Downward API, status.podIP). Required with -peer-dns or -peers")
	fs.StringVar(&c.PeerDNS, "peer-dns", "", "headless Service name that resolves to every running streamer (in Kubernetes)")
	fs.StringVar(&peers, "peers", "", "comma-separated streamer IDs, for local runs; replaces -peer-dns")
	fs.StringVar(&c.BrokerDNS, "broker-dns", "", "headless Service name that resolves to every broker (in Kubernetes)")
	fs.StringVar(&c.BrokerPort, "broker-port", "9000", "port the brokers listen on, used with -broker-dns")
	fs.StringVar(&brokers, "broker-addrs", "", "comma-separated broker host:port list, for local runs; replaces -broker-dns")
	fs.DurationVar(&c.Interval, "interval", 10*time.Second, "time between passes; each pass sends every reading of this streamer's GPUs once")
	fs.IntVar(&c.BatchSize, "batch-size", 100, "most readings sent to a broker at once")
	fs.IntVar(&c.HandoffPasses, "handoff-passes", 1, "passes to keep sending the GPUs given away when the list of streamers changes, so that none goes unsent while the others catch up; 0 turns it off")
	fs.DurationVar(&c.PublishTimeout, "publish-timeout", 5*time.Second, "give up on a batch after this long and drop it, so that old data is not sent late")
	fs.StringVar(&c.AdminAddr, "admin-addr", ":9100", "address for /healthz, /readyz and /metrics")
	fs.StringVar(&c.LogLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.LogFormat, "log-format", "json", "json or text")
	if err := config.Load(fs, "STREAMER_", args, getenv); err != nil {
		return Config{}, err
	}
	c.PeerAddrs, c.BrokerAddrs = splitList(peers), splitList(brokers)
	return c, c.validate()
}

// splitList splits a comma-separated list, leaving out spaces and empty items.
func splitList(s string) (out []string) {
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func (c Config) validate() error {
	switch {
	case c.RecordingPath == "":
		return errors.New("recording is required")
	case c.BrokerDNS == "" && len(c.BrokerAddrs) == 0:
		return errors.New("one of broker-dns or broker-addrs is required")
	case (c.PeerDNS != "" || len(c.PeerAddrs) > 0) && c.SelfID == "":
		// Without its ID a streamer is never in the list, and would send nothing.
		return errors.New("self-id is required with peer-dns or peers")
	case c.Interval <= 0 || c.PublishTimeout <= 0 || c.BatchSize <= 0:
		return errors.New("interval, publish-timeout and batch-size must be positive")
	case c.HandoffPasses < 0:
		return errors.New("handoff-passes must not be negative")
	}
	return nil
}
