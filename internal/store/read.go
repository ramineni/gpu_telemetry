package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// MaxPageSize is the most rows one page may hold. It bounds the memory of a
// single query, whatever a caller asks for.
const MaxPageSize = 10000

// ErrGPUNotFound means the database has no GPU with the requested UUID.
var ErrGPUNotFound = errors.New("store: GPU not found")

// KnownGPU is a GPU as listed by the API: its details and when it was first
// and last seen. LastSeen is accurate to about a minute, because the collector
// does not rewrite a GPU's row for every reading.
type KnownGPU struct {
	UUID          string
	Index         int16
	Device        string
	ModelName     string
	Hostname      string
	DriverVersion string // empty means unknown
	FirstSeen     time.Time
	LastSeen      time.Time
}

// GPUPage is one page of GPUs in UUID order.
type GPUPage struct {
	GPUs []KnownGPU
	// More says there are GPUs after this page. Continue with After set to the
	// UUID of the last GPU here.
	More bool
}

const listGPUsSQL = `
SELECT uuid, gpu_index, device, model_name, hostname, COALESCE(driver_version, ''), first_seen, last_seen
FROM gpus
WHERE uuid > $1
ORDER BY uuid
LIMIT $2`

// ListGPUs returns up to limit GPUs whose UUID sorts after the given one, in
// UUID order. An empty after starts at the beginning. limit must be between 1
// and MaxPageSize.
func (db *TelemetryDB) ListGPUs(ctx context.Context, after string, limit int) (GPUPage, error) {
	if err := checkLimit(limit); err != nil {
		return GPUPage{}, err
	}
	// One more than asked for tells whether another page exists.
	rows, err := db.pool.Query(ctx, listGPUsSQL, after, limit+1)
	if err != nil {
		return GPUPage{}, fmt.Errorf("store: list GPUs: %w", err)
	}
	gpus, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (g KnownGPU, err error) {
		err = r.Scan(&g.UUID, &g.Index, &g.Device, &g.ModelName, &g.Hostname, &g.DriverVersion, &g.FirstSeen, &g.LastSeen)
		g.FirstSeen, g.LastSeen = g.FirstSeen.UTC(), g.LastSeen.UTC()
		return g, err
	})
	if err != nil {
		return GPUPage{}, fmt.Errorf("store: list GPUs: %w", err)
	}
	more := len(gpus) > limit
	if more {
		gpus = gpus[:limit]
	}
	return GPUPage{GPUs: gpus, More: more}, nil
}

// ReadingKey says where in a GPU's readings a page ends. Readings are in
// order of Timestamp, then MetricName, and this pair is unique per GPU.
type ReadingKey struct {
	Timestamp  time.Time
	MetricName string
}

// ReadingsQuery asks for one page of one GPU's readings, in time order.
type ReadingsQuery struct {
	GPUUUID string
	// Start and End bound the time of the readings, both inclusive. A nil
	// bound is open.
	Start, End *time.Time
	// After continues a previous page: only readings after this key are
	// returned. When set, Start is not used, because the key is already
	// inside the range (docs/database.md explains why this is faster).
	After *ReadingKey
	// Limit is the page size, between 1 and MaxPageSize.
	Limit int
}

// ReadingsPage is one page of a GPU's readings.
type ReadingsPage struct {
	Readings []Reading
	// More says there are readings after this page. Continue with After set to
	// the last reading's time and metric.
	More bool
}

// ReadReadings returns one page of a GPU's readings in time order. It returns
// ErrGPUNotFound if the GPU is unknown, so the caller can tell "no readings in
// this range" from "no such GPU".
func (db *TelemetryDB) ReadReadings(ctx context.Context, q ReadingsQuery) (ReadingsPage, error) {
	if err := checkLimit(q.Limit); err != nil {
		return ReadingsPage{}, err
	}
	sql, args := readingsSQL(q)
	rows, err := db.pool.Query(ctx, sql, args...)
	if err != nil {
		return ReadingsPage{}, fmt.Errorf("store: read readings: %w", err)
	}
	// The slice grows as rows arrive, up to Limit+1, so a small result does
	// not reserve a large buffer.
	readings, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (rd Reading, err error) {
		var namespace, pod, container *string
		rd.GPUUUID = q.GPUUUID
		if err = r.Scan(&rd.Timestamp, &rd.MetricName, &rd.Value, &namespace, &pod, &container); err != nil {
			return rd, err
		}
		rd.Timestamp = rd.Timestamp.UTC()
		rd.Namespace, rd.Pod, rd.Container = deref(namespace), deref(pod), deref(container)
		return rd, nil
	})
	if err != nil {
		return ReadingsPage{}, fmt.Errorf("store: read readings: %w", err)
	}
	if len(readings) == 0 {
		// A reading cannot exist without its GPU, so only an empty page needs
		// the check.
		if err := db.checkGPUExists(ctx, q.GPUUUID); err != nil {
			return ReadingsPage{}, err
		}
		return ReadingsPage{}, nil
	}
	more := len(readings) > q.Limit
	if more {
		readings = readings[:q.Limit]
	}
	return ReadingsPage{Readings: readings, More: more}, nil
}

// readingsSQL builds the query of docs/database.md, with each condition added
// only when the caller gave it. The values are always parameters; only the
// fixed text of the conditions is joined.
func readingsSQL(q ReadingsQuery) (string, []any) {
	args := []any{q.GPUUUID}
	where := []string{"gpu_uuid = $1"}
	add := func(condition string, values ...any) {
		// A condition's placeholders are numbered from the arguments so far.
		n := len(args)
		args = append(args, values...)
		where = append(where, fmt.Sprintf(condition, placeholders(n, len(values))...))
	}
	if q.After != nil {
		add("(ts, metric_name) > (%s, %s)", q.After.Timestamp, q.After.MetricName)
	} else if q.Start != nil {
		add("ts >= %s", *q.Start)
	}
	if q.End != nil {
		add("ts <= %s", *q.End)
	}
	args = append(args, q.Limit+1)
	return "SELECT ts, metric_name, value, namespace, pod, container FROM telemetry WHERE " +
		strings.Join(where, " AND ") +
		" ORDER BY ts, metric_name LIMIT $" + strconv.Itoa(len(args)), args
}

// placeholders returns "$n+1", "$n+2" and so on, count of them.
func placeholders(n, count int) []any {
	out := make([]any, count)
	for i := range out {
		out[i] = "$" + strconv.Itoa(n+i+1)
	}
	return out
}

func (db *TelemetryDB) checkGPUExists(ctx context.Context, uuid string) error {
	var one int
	err := db.pool.QueryRow(ctx, `SELECT 1 FROM gpus WHERE uuid = $1`, uuid).Scan(&one)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrGPUNotFound
	case err != nil:
		return fmt.Errorf("store: check GPU exists: %w", err)
	}
	return nil
}

func checkLimit(limit int) error {
	if limit < 1 || limit > MaxPageSize {
		return fmt.Errorf("store: page size %d is outside 1 to %d", limit, MaxPageSize)
	}
	return nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
