// Package readingrules says which GPU readings the pipeline accepts. The
// collector applies the rules to every message it receives, and the streamer
// applies the same rules to its recording when it starts, so that a recording
// the collector would reject is refused at once, with the line of the file,
// instead of being streamed for hours and counted as rejected downstream.
//
// Only the rules that depend on the reading alone are here. The time rules
// need the collector's clock, so they stay in the collector.
package readingrules

import (
	"fmt"
	"math"
	"strings"

	telemetryv1 "gputelemetry/proto/telemetry/v1"
)

// The reasons a reading is refused. They are also the values of the "reason"
// label on collector_messages_rejected_total, so they stay few and stable.
const (
	ReasonMissingField = "missing_field" // a field the database needs is empty
	ReasonBadValue     = "bad_value"     // the value is NaN or infinite, or the GPU index is out of range
	ReasonBadText      = "bad_text"      // text the database cannot store
)

// MaxTextBytes is the longest accepted text field, such as a hostname. It
// keeps one broken streamer from filling the database with junk.
const MaxTextBytes = 256

// Fault says why a reading cannot be saved. Retrying cannot help, because the
// reading itself is at fault.
type Fault struct {
	Reason string // one of the Reason constants
	Detail string // for the log, for example "hostname is empty"
}

func (f *Fault) Error() string { return f.Reason + ": " + f.Detail }

func fault(reason, format string, args ...any) *Fault {
	return &Fault{Reason: reason, Detail: fmt.Sprintf(format, args...)}
}

// Check returns the first reason m cannot be saved, or nil. It checks
// everything the database would otherwise refuse, because one refused row
// fails the whole batch it is in.
func Check(m *telemetryv1.Reading) *Fault {
	for _, f := range []struct{ name, value string }{
		{"gpu_uuid", m.GpuUuid}, {"metric_name", m.MetricName}, {"hostname", m.Hostname},
		{"model_name", m.ModelName}, {"device", m.Device},
	} {
		if f.value == "" {
			return fault(ReasonMissingField, "%s is empty", f.name)
		}
	}
	if m.GpuIndex > math.MaxInt16 {
		return fault(ReasonBadValue, "gpu_index %d is out of range", m.GpuIndex)
	}
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		return fault(ReasonBadValue, "value is %v", m.Value)
	}
	for _, f := range []struct{ name, value string }{
		{"gpu_uuid", m.GpuUuid}, {"metric_name", m.MetricName}, {"hostname", m.Hostname}, {"model_name", m.ModelName},
		{"device", m.Device}, {"driver_version", m.DriverVersion}, {"namespace", m.Namespace}, {"pod", m.Pod}, {"container", m.Container},
	} {
		if len(f.value) > MaxTextBytes {
			return fault(ReasonBadText, "%s is %d bytes, the limit is %d", f.name, len(f.value), MaxTextBytes)
		}
		// PostgreSQL refuses a NUL byte in text.
		if strings.IndexByte(f.value, 0) >= 0 {
			return fault(ReasonBadText, "%s contains a NUL byte", f.name)
		}
	}
	return nil
}
