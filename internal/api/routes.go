package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"gputelemetry/internal/store"
)

// GPU is one GPU of the cluster.
type GPU struct {
	UUID          string    `json:"uuid" doc:"Identifies the GPU everywhere in the API. gpu_index repeats on every host, so it cannot." example:"GPU-5fd4f087-86f3-7a43-b711-4771313afc50"`
	Index         int16     `json:"gpu_index" doc:"The GPU's slot on its host, from 0." example:"0"`
	Device        string    `json:"device" example:"nvidia0"`
	ModelName     string    `json:"model_name" example:"NVIDIA H100 80GB HBM3"`
	Hostname      string    `json:"hostname" example:"mtv5-dgx1-hgpu-031"`
	DriverVersion string    `json:"driver_version,omitempty" doc:"Left out when unknown." example:"535.129.03"`
	FirstSeen     time.Time `json:"first_seen" doc:"When the pipeline first received a reading of this GPU."`
	LastSeen      time.Time `json:"last_seen" doc:"When it last received one. Accurate to about a minute."`
}

// Reading is one metric value of one GPU at one time.
type Reading struct {
	Timestamp  time.Time `json:"timestamp" doc:"When the value was taken, with microsecond precision, in UTC."`
	MetricName string    `json:"metric_name" example:"DCGM_FI_DEV_GPU_UTIL"`
	Value      float64   `json:"value" example:"97"`
	Namespace  string    `json:"namespace,omitempty" doc:"Workload that used the GPU. Left out when unknown."`
	Pod        string    `json:"pod,omitempty" doc:"Left out when unknown."`
	Container  string    `json:"container,omitempty" doc:"Left out when unknown."`
}

type listGPUsInput struct {
	Limit  int    `query:"limit" default:"1000" minimum:"1" maximum:"10000" doc:"Most GPUs to return."`
	Cursor string `query:"cursor" doc:"The next_cursor of the previous response, to get the page after it."`
}

type listGPUsOutput struct {
	Body struct {
		GPUs       []GPU  `json:"gpus" nullable:"false" doc:"In order of uuid."`
		NextCursor string `json:"next_cursor,omitempty" doc:"Present when there are more GPUs. Pass it as cursor to get them."`
	}
}

type telemetryInput struct {
	UUID      string `path:"uuid" maxLength:"256" doc:"The GPU's uuid, as listed by /api/v1/gpus." example:"GPU-5fd4f087-86f3-7a43-b711-4771313afc50"`
	StartTime string `query:"start_time" format:"date-time" doc:"Earliest reading to return, inclusive (RFC 3339). Without it, readings from the beginning. Ignored when cursor is set, because the cursor already lies inside the range." example:"2025-07-18T20:42:00Z"`
	EndTime   string `query:"end_time" format:"date-time" doc:"Latest reading to return, inclusive (RFC 3339). Without it there is no upper limit, so readings stamped ahead of the gateway clock (the collector accepts up to an hour ahead) are returned too." example:"2025-07-18T20:43:00Z"`
	Limit     int    `query:"limit" default:"1000" minimum:"1" maximum:"10000" doc:"Most readings to return."`
	Cursor    string `query:"cursor" doc:"The next_cursor of the previous response, to get the page after it. Repeat the same end_time."`
}

type telemetryOutput struct {
	Body struct {
		GPUUUID    string    `json:"gpu_uuid"`
		Readings   []Reading `json:"readings" nullable:"false" doc:"In order of timestamp, then metric_name. Empty when nothing falls in the range."`
		NextCursor string    `json:"next_cursor,omitempty" doc:"Present when there are more readings. Pass it as cursor, with the same end_time, to get them."`
	}
}

// register adds the routes to h.
func (a *API) register(h huma.API) {
	huma.Register(h, huma.Operation{
		OperationID: "list-gpus",
		Method:      http.MethodGet,
		Path:        "/api/v1/gpus",
		Summary:     "List GPUs",
		Description: "Every GPU that has sent readings, in order of uuid, one page at a time.",
		Tags:        []string{"GPUs"},
		Errors:      []int{http.StatusBadRequest, http.StatusServiceUnavailable},
	}, a.listGPUs)

	huma.Register(h, huma.Operation{
		OperationID: "get-gpu-telemetry",
		Method:      http.MethodGet,
		Path:        "/api/v1/gpus/{uuid}/telemetry",
		Summary:     "Get a GPU's telemetry",
		Description: "The readings of one GPU between start_time and end_time, both inclusive, in time order, one page at a time. " +
			"A known GPU with no readings in the range gets an empty list; an unknown GPU gets 404.",
		Tags:   []string{"Telemetry"},
		Errors: []int{http.StatusBadRequest, http.StatusNotFound, http.StatusServiceUnavailable},
	}, a.getTelemetry)
}

func (a *API) listGPUs(ctx context.Context, in *listGPUsInput) (*listGPUsOutput, error) {
	after, err := decodeGPUCursor(in.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	page, err := a.reader.ListGPUs(ctx, after, in.Limit)
	if err != nil {
		return nil, a.databaseError(ctx, "list GPUs", err)
	}
	out := &listGPUsOutput{}
	out.Body.GPUs = make([]GPU, 0, len(page.GPUs)) // never null in JSON
	for _, g := range page.GPUs {
		out.Body.GPUs = append(out.Body.GPUs, GPU{
			UUID: g.UUID, Index: g.Index, Device: g.Device, ModelName: g.ModelName, Hostname: g.Hostname,
			DriverVersion: g.DriverVersion, FirstSeen: g.FirstSeen, LastSeen: g.LastSeen,
		})
	}
	if page.More {
		out.Body.NextCursor = encodeGPUCursor(page.GPUs[len(page.GPUs)-1].UUID)
	}
	return out, nil
}

func (a *API) getTelemetry(ctx context.Context, in *telemetryInput) (*telemetryOutput, error) {
	if !validText(in.UUID) {
		return nil, huma.Error400BadRequest("uuid is not valid text")
	}
	// The times are strings so that "not given" is distinguishable from a
	// time that happens to be zero; Huma has already checked the format.
	start, err := parseTime("start_time", in.StartTime)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	end, err := parseTime("end_time", in.EndTime)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if start != nil && end != nil && start.After(*end) {
		return nil, huma.Error400BadRequest("start_time is after end_time")
	}
	after, err := decodeReadingCursor(in.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	page, err := a.reader.ReadReadings(ctx, store.ReadingsQuery{
		GPUUUID: in.UUID, Start: start, End: end, After: after, Limit: in.Limit,
	})
	if err != nil {
		return nil, a.databaseError(ctx, "read readings", err)
	}
	out := &telemetryOutput{}
	out.Body.GPUUUID = in.UUID
	out.Body.Readings = make([]Reading, 0, len(page.Readings)) // never null in JSON
	for _, r := range page.Readings {
		out.Body.Readings = append(out.Body.Readings, Reading{
			Timestamp: r.Timestamp, MetricName: r.MetricName, Value: r.Value,
			Namespace: r.Namespace, Pod: r.Pod, Container: r.Container,
		})
	}
	if page.More {
		last := page.Readings[len(page.Readings)-1]
		out.Body.NextCursor = encodeReadingCursor(store.ReadingKey{Timestamp: last.Timestamp, MetricName: last.MetricName})
	}
	return out, nil
}

// parseTime reads an optional RFC 3339 time. An empty string means the
// caller did not give one, and returns nil.
func parseTime(name, value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, fmt.Errorf("%s is not an RFC 3339 time such as 2025-07-18T20:42:00Z", name)
	}
	return &t, nil
}
