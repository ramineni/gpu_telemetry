package collector

import (
	"fmt"
	"math"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/store"
	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

// Why a message was rejected. These are also the values of the "reason" label
// on collector_messages_rejected_total, so they stay few and stable.
const (
	reasonUnreadable   = "unreadable"    // the payload is not a Reading
	reasonMissingField = "missing_field" // a field the database needs is empty
	reasonBadValue     = "bad_value"     // the value is NaN or infinite
	reasonBadTimestamp = "bad_timestamp" // the time is missing or too far ahead
	reasonBadText      = "bad_text"      // text the database cannot store
	reasonRefused      = "db_refused"    // the database refused this reading on its own
)

// Limits on what is accepted. They keep one broken streamer from filling the
// database with junk.
const (
	// maxFutureSkew is how far ahead of the collector's clock a reading may
	// be. A larger gap means a wrong clock, and such a reading would not
	// expire when it should.
	maxFutureSkew = time.Hour
	// maxTextBytes is the longest accepted text field, such as a hostname.
	maxTextBytes = 256
)

// rejection says why a message cannot be saved. Retrying cannot help, because
// the message itself is at fault.
type rejection struct {
	reason string // one of the reason constants
	detail string // for the log, for example "hostname is empty"
}

func (r *rejection) Error() string { return r.reason + ": " + r.detail }

func reject(reason, format string, args ...any) *rejection {
	return &rejection{reason: reason, detail: fmt.Sprintf(format, args...)}
}

// readingFromMessage unpacks a message into the GPU and the reading it carries.
// It checks everything the database would otherwise refuse, because one
// refused row would fail the whole batch, and every retry of it. now is the
// collector's clock. The error is a *rejection.
func readingFromMessage(d client.Delivery, now time.Time) (store.GPU, store.Reading, *rejection) {
	var m telemetryv1.Reading
	if err := proto.Unmarshal(d.Message.Payload, &m); err != nil {
		return store.GPU{}, store.Reading{}, reject(reasonUnreadable, "not a telemetry reading: %v", err)
	}

	for _, f := range []struct{ name, value string }{
		{"gpu_uuid", m.GpuUuid}, {"metric_name", m.MetricName}, {"hostname", m.Hostname},
		{"model_name", m.ModelName}, {"device", m.Device},
	} {
		if f.value == "" {
			return store.GPU{}, store.Reading{}, reject(reasonMissingField, "%s is empty", f.name)
		}
	}
	if m.GpuIndex > math.MaxInt16 {
		return store.GPU{}, store.Reading{}, reject(reasonBadValue, "gpu_index %d is out of range", m.GpuIndex)
	}
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		return store.GPU{}, store.Reading{}, reject(reasonBadValue, "value is %v", m.Value)
	}
	if m.Timestamp == nil || !m.Timestamp.IsValid() {
		return store.GPU{}, store.Reading{}, reject(reasonBadTimestamp, "timestamp is missing or invalid")
	}
	ts := m.Timestamp.AsTime().Truncate(time.Microsecond) // the database keeps microseconds
	if ts.After(now.Add(maxFutureSkew)) {
		return store.GPU{}, store.Reading{}, reject(reasonBadTimestamp, "timestamp %s is more than %s ahead", ts.Format(time.RFC3339), maxFutureSkew)
	}
	for _, f := range []struct{ name, value string }{
		{"gpu_uuid", m.GpuUuid}, {"metric_name", m.MetricName}, {"hostname", m.Hostname}, {"model_name", m.ModelName},
		{"device", m.Device}, {"driver_version", m.DriverVersion}, {"namespace", m.Namespace}, {"pod", m.Pod}, {"container", m.Container},
	} {
		if len(f.value) > maxTextBytes {
			return store.GPU{}, store.Reading{}, reject(reasonBadText, "%s is %d bytes, the limit is %d", f.name, len(f.value), maxTextBytes)
		}
		// PostgreSQL refuses a NUL byte in text.
		if strings.IndexByte(f.value, 0) >= 0 {
			return store.GPU{}, store.Reading{}, reject(reasonBadText, "%s contains a NUL byte", f.name)
		}
	}

	gpu := store.GPU{
		UUID: m.GpuUuid, Index: int16(m.GpuIndex), Device: m.Device, ModelName: m.ModelName,
		Hostname: m.Hostname, DriverVersion: m.DriverVersion, SeenAt: ts,
	}
	reading := store.Reading{
		GPUUUID: m.GpuUuid, Timestamp: ts, MetricName: m.MetricName, Value: m.Value,
		Namespace: m.Namespace, Pod: m.Pod, Container: m.Container,
	}
	return gpu, reading, nil
}
