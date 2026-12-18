// Package streamer replays a recording of GPU readings into the message queue.
//
// A real cluster would feed it from DCGM; here a streamer reads a CSV that was
// recorded from one, and sends it again and again with the current time on
// every reading. Several streamers share the work: each sends only the GPUs
// it owns (see Owner), so every GPU is sent once.
package streamer

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"unicode/utf8"

	"gputelemetry/internal/mq/client"
	"gputelemetry/internal/readingrules"
)

// MetricValue is one metric of a GPU as it appears in the recording.
type MetricValue struct {
	Name      string // for example "DCGM_FI_DEV_GPU_UTIL"
	Value     float64
	Namespace string // the workload using the GPU; empty in the sample file
	Pod       string
	Container string
}

// RecordedGPU is one GPU of the recording and its metrics.
type RecordedGPU struct {
	UUID          string
	Index         uint32 // slot on the host
	Device        string
	ModelName     string
	Hostname      string
	DriverVersion string
	Metrics       []MetricValue
}

// Recording is the GPUs of the recording, in the order of the file.
type Recording struct {
	GPUs []RecordedGPU
}

// Readings returns how many readings one full pass sends.
func (r *Recording) Readings() (n int) {
	for _, g := range r.GPUs {
		n += len(g.Metrics)
	}
	return n
}

// columns the recording must have. They are found by name, so the order in the
// file does not matter. The "timestamp" column is ignored: readings are sent
// with the time they are sent.
var columns = []string{"metric_name", "gpu_id", "device", "uuid", "modelName", "Hostname", "container", "pod", "namespace", "value", "labels_raw"}

// driverVersion finds the driver version in the labels of a row, which are
// Prometheus labels: DCGM_FI_DRIVER_VERSION="535.129.03",Hostname="...",...
var driverVersion = regexp.MustCompile(`DCGM_FI_DRIVER_VERSION="([^"]*)"`)

// LoadRecording reads a recording from r. The file is part of the streamer's
// image, so anything wrong with it is a mistake in the build, and the streamer
// should refuse to start; every error names the line.
//
// Rows of one GPU may be anywhere in the file. A GPU must have the same
// details on all its rows and each metric only once, because the database
// keeps one reading per GPU, time and metric.
func LoadRecording(r io.Reader) (*Recording, error) {
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if errors.Is(err, io.EOF) {
		return nil, errors.New("recording is empty")
	}
	if err != nil {
		return nil, fmt.Errorf("read recording header: %w", err)
	}
	col := make(map[string]int, len(header))
	for i, name := range header {
		col[name] = i
	}
	for _, name := range columns {
		if _, ok := col[name]; !ok {
			return nil, fmt.Errorf("recording has no %q column", name)
		}
	}

	rec := &Recording{}
	byUUID := make(map[string]int)       // UUID -> index in rec.GPUs
	seen := make(map[[2]string]struct{}) // (UUID, metric) already loaded
	for {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read recording: %w", err)
		}
		line, _ := cr.FieldPos(0)
		get := func(name string) string { return row[col[name]] }

		value, err := strconv.ParseFloat(get("value"), 64)
		if err != nil {
			return nil, fmt.Errorf("recording line %d: value: %w", line, err)
		}
		index, err := strconv.ParseUint(get("gpu_id"), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("recording line %d: gpu_id: %w", line, err)
		}
		gpu := RecordedGPU{
			UUID: get("uuid"), Index: uint32(index), Device: get("device"), ModelName: get("modelName"), Hostname: get("Hostname"),
		}
		if m := driverVersion.FindStringSubmatch(get("labels_raw")); m != nil {
			gpu.DriverVersion = m[1]
		}
		metric := MetricValue{
			Name: get("metric_name"), Value: value, Namespace: get("namespace"), Pod: get("pod"), Container: get("container"),
		}
		// The queue message holds text as UTF-8, and cannot be built from anything else.
		for _, f := range row {
			if !utf8.ValidString(f) {
				return nil, fmt.Errorf("recording line %d: text is not valid UTF-8", line)
			}
		}
		if gpu.UUID == "" || metric.Name == "" {
			return nil, fmt.Errorf("recording line %d: uuid and metric_name must not be empty", line)
		}
		// The collector refuses a reading with an empty detail, text it cannot
		// store, or a value it cannot use, and the broker refuses a long ID.
		// Such a row would be streamed every pass and only counted as rejected
		// downstream, so the streamer refuses to start with it.
		if f := readingrules.Check(readingOf(&gpu, metric, nil)); f != nil {
			return nil, fmt.Errorf("recording line %d: the collector would reject this reading: %s", line, f.Detail)
		}
		if n := len(messageID(gpu.UUID, metric.Name, math.MinInt64)); n > client.MaxIDBytes {
			return nil, fmt.Errorf("recording line %d: the message ID of %s would be %d bytes, the brokers' limit is %d", line, metric.Name, n, client.MaxIDBytes)
		}
		if _, dup := seen[[2]string{gpu.UUID, metric.Name}]; dup {
			return nil, fmt.Errorf("recording line %d: %s appears twice for %s", line, metric.Name, gpu.UUID)
		}
		seen[[2]string{gpu.UUID, metric.Name}] = struct{}{}

		i, known := byUUID[gpu.UUID]
		if !known {
			i = len(rec.GPUs)
			byUUID[gpu.UUID] = i
			rec.GPUs = append(rec.GPUs, gpu)
		} else if first := rec.GPUs[i]; !sameDetails(first, gpu) {
			return nil, fmt.Errorf("recording line %d: %s has different details than on its first row", line, gpu.UUID)
		}
		rec.GPUs[i].Metrics = append(rec.GPUs[i].Metrics, metric)
	}
	if len(rec.GPUs) == 0 {
		return nil, errors.New("recording has no readings")
	}
	return rec, nil
}

// sameDetails reports whether a and b describe the same GPU, ignoring metrics.
func sameDetails(a, b RecordedGPU) bool {
	a.Metrics, b.Metrics = nil, nil
	return a.UUID == b.UUID && a.Index == b.Index && a.Device == b.Device && a.ModelName == b.ModelName &&
		a.Hostname == b.Hostname && a.DriverVersion == b.DriverVersion
}
