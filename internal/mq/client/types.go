// Package client lets streamers and collectors use the broker fleet. A
// StreamerClient publishes to whichever broker is available, and a CollectorClient fetches
// from all of them. See README.md in this directory for the design.
package client

import (
	"errors"
	"log/slog"
	"time"
)

// Message is one unit of data. The queue does not look inside Payload. ID
// identifies the message, so that a collector can discard repeats.
type Message struct {
	ID      string
	Payload []byte
}

// Delivery is a message leased to a collector.
type Delivery struct {
	Offset  uint64 // position in the broker's log
	Message Message
	Attempt uint32 // 1 for the first delivery, 2 for the first redelivery, ...
}

var (
	// ErrInvalid means the request can never succeed, for example an empty
	// batch or a message without an ID. Retrying does not help.
	ErrInvalid = errors.New("client: invalid request")
	// ErrClosed means the StreamerClient was closed.
	ErrClosed = errors.New("client: closed")
)

// Limits shared with the broker.
const (
	maxIDLen = 256

	// MaxIDBytes is the longest message ID a broker accepts.
	MaxIDBytes = maxIDLen
	// maxCallBytes matches the broker's gRPC message limit.
	maxCallBytes = 4 << 20
)

// Timing defaults shared by the StreamerClient and CollectorClient.
const (
	defaultRefresh     = 5 * time.Second
	defaultMinBackoff  = 100 * time.Millisecond
	defaultMaxBackoff  = 5 * time.Second
	resolveTimeout     = 5 * time.Second
	keepaliveInterval  = 30 * time.Second
	keepaliveTimeout   = 10 * time.Second
	connectBackoffBase = 100 * time.Millisecond
	connectBackoffMax  = 5 * time.Second
)

// streak logs a run of consecutive failures once, at the first failure and
// again when it ends, instead of on every retry.
type streak struct {
	log   *slog.Logger
	what  string
	count int
}

func (s *streak) fail(err error, args ...any) {
	s.count++
	if s.count == 1 {
		s.log.Warn(s.what+" failing; will keep retrying", append(args, "error", err)...)
		return
	}
	s.log.Debug(s.what+" still failing", append(args, "error", err, "failures", s.count)...)
}

func (s *streak) ok(args ...any) {
	if s.count > 0 {
		s.log.Info(s.what+" recovered", append(args, "failures", s.count)...)
		s.count = 0
	}
}
