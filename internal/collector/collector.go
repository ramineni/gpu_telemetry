// Package collector turns messages from the queue into rows in the telemetry
// database. A Collector is the handler given to a client.CollectorClient: it
// receives each batch of messages, saves the readings in one transaction, and
// reports whether the batch can be acknowledged.
package collector

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/store"
)

// maxRejectLogs limits the log lines for rejected messages in one batch, so a
// streamer sending only bad data cannot flood the log. The metric still counts
// every one.
const maxRejectLogs = 5

// payloadPreviewBytes is how much of a rejected payload is logged.
const payloadPreviewBytes = 32

// ReadingSaver is the database as the Collector uses it. *store.TelemetryDB
// implements it.
type ReadingSaver interface {
	// SaveReadings stores the readings and their GPUs in one transaction and
	// returns how many readings were new. See store.TelemetryDB.SaveReadings.
	SaveReadings(ctx context.Context, gpus []store.GPU, readings []store.Reading) (inserted int, err error)
}

// Options configures a Collector.
type Options struct {
	Logger  *slog.Logger // default slog.Default()
	Metrics *Metrics     // optional
}

// Collector saves batches of queue messages. It is safe for concurrent use,
// because a CollectorClient may run one batch per broker at the same time.
type Collector struct {
	saver   ReadingSaver
	log     *slog.Logger
	metrics *Metrics
	now     func() time.Time // the collector's clock; replaced in tests
}

// New returns a Collector that saves to saver.
func New(saver ReadingSaver, opts Options) *Collector {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Collector{saver: saver, log: opts.Logger, metrics: opts.Metrics, now: time.Now}
}

// HandleBatch saves the readings in batch. It matches client.Handler.
//
// What happens to each message:
//   - A valid reading is saved. One that was saved before, because its message
//     was delivered twice, is skipped by the database.
//   - A message that can never be saved (see readingFromMessage) is logged,
//     counted and dropped. It is acknowledged with the rest of the batch.
//     Leaving it unacknowledged would retry the good messages along with it,
//     until the broker gave up on the whole batch.
//
// If the database fails, HandleBatch returns an error and saves nothing, so
// the whole batch is delivered again after its lease expires. The database
// must not be left half-written: SaveReadings is a single transaction.
func (c *Collector) HandleBatch(ctx context.Context, batch []client.Delivery) error {
	if len(batch) == 0 {
		return nil
	}
	c.metrics.receivedMessages(len(batch))

	now := c.now()
	gpus := make([]store.GPU, 0, len(batch))
	readings := make([]store.Reading, 0, len(batch))
	rejected, maxAttempt := 0, uint32(0)
	for _, d := range batch {
		maxAttempt = max(maxAttempt, d.Attempt)
		gpu, reading, rej := readingFromMessage(d, now)
		if rej != nil {
			c.metrics.rejectedMessage(rej.reason)
			if rejected++; rejected <= maxRejectLogs {
				c.log.Warn("rejected a message; it is acknowledged and dropped",
					"message_id", d.Message.ID, "offset", d.Offset, "reason", rej.reason, "detail", rej.detail,
					"payload_start", hex.EncodeToString(d.Message.Payload[:min(len(d.Message.Payload), payloadPreviewBytes)]))
			}
			continue
		}
		gpus, readings = append(gpus, gpu), append(readings, reading)
	}
	if rejected > maxRejectLogs {
		c.log.Warn("rejected more messages in this batch", "not_logged", rejected-maxRejectLogs, "rejected", rejected, "batch", len(batch))
	}
	if len(readings) == 0 {
		return nil // nothing valid, and nothing to retry
	}

	start := time.Now()
	inserted, err := c.saver.SaveReadings(ctx, gpus, readings)
	c.metrics.saveTook(time.Since(start))
	if err != nil {
		c.metrics.saveFailed()
		// The client logs this error, so it is not logged here as well. The
		// attempt number shows how close the batch is to the broker's limit.
		return fmt.Errorf("collector: save %d readings (delivery attempt %d): %w", len(readings), maxAttempt, err)
	}
	c.metrics.savedReadings(inserted, len(readings)-inserted)
	c.log.Debug("saved batch", "messages", len(batch), "new_readings", inserted,
		"repeats", len(readings)-inserted, "rejected", rejected)
	return nil
}
