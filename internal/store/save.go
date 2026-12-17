package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// upsertGPUs adds new GPUs and refreshes known ones. A known GPU is changed
// only by a newer reading, and only if its details differ or its last_seen is
// over a minute old. That stops a flood of identical writes, and stops a
// delayed message from restoring an old hostname.
//
// ORDER BY makes every transaction lock GPU rows in the same order, so two
// collectors saving at once cannot deadlock.
const upsertGPUs = `
INSERT INTO gpus AS g (uuid, gpu_index, device, model_name, hostname, driver_version, first_seen, last_seen)
SELECT uuid, gpu_index, device, model_name, hostname, NULLIF(driver_version, ''), seen_at, seen_at
FROM unnest($1::text[], $2::smallint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::timestamptz[])
     AS x (uuid, gpu_index, device, model_name, hostname, driver_version, seen_at)
ORDER BY uuid
ON CONFLICT (uuid) DO UPDATE SET
    gpu_index      = EXCLUDED.gpu_index,
    device         = EXCLUDED.device,
    model_name     = EXCLUDED.model_name,
    hostname       = EXCLUDED.hostname,
    driver_version = EXCLUDED.driver_version,
    last_seen      = EXCLUDED.last_seen
WHERE EXCLUDED.last_seen > g.last_seen
  AND (EXCLUDED.last_seen > g.last_seen + interval '1 minute'
       OR (EXCLUDED.gpu_index, EXCLUDED.device, EXCLUDED.model_name, EXCLUDED.hostname, EXCLUDED.driver_version)
          IS DISTINCT FROM (g.gpu_index, g.device, g.model_name, g.hostname, g.driver_version))`

// insertReadings adds readings. A reading that is already there, because its
// message was delivered twice, is skipped without an error.
const insertReadings = `
INSERT INTO telemetry (gpu_uuid, ts, metric_name, value, namespace, pod, container)
SELECT gpu_uuid, ts, metric_name, value, NULLIF(namespace, ''), NULLIF(pod, ''), NULLIF(container, '')
FROM unnest($1::text[], $2::timestamptz[], $3::text[], $4::float8[], $5::text[], $6::text[], $7::text[])
     AS x (gpu_uuid, ts, metric_name, value, namespace, pod, container)
ON CONFLICT DO NOTHING`

// SaveReadings saves readings and the GPUs they came from in one transaction,
// and returns how many readings were new. Readings that were already saved are
// skipped, so saving a batch again is harmless.
//
// gpus must include every GPU named in readings, and may list a GPU more than
// once: the newest entry is used. On error nothing is saved and the whole
// batch can be tried again. If ctx ends while the commit is in flight, the
// outcome is unknown, which is safe for the same reason.
func (db *TelemetryDB) SaveReadings(ctx context.Context, gpus []GPU, readings []Reading) (inserted int, err error) {
	if len(readings) == 0 {
		return 0, nil
	}
	gpus = latestPerGPU(gpus)
	err = pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, upsertGPUs, gpuColumns(gpus)...); err != nil {
			return fmt.Errorf("save GPUs: %w", err)
		}
		tag, err := tx.Exec(ctx, insertReadings, readingColumns(readings)...)
		if err != nil {
			return fmt.Errorf("insert readings: %w", err)
		}
		inserted = int(tag.RowsAffected())
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("store: %w", err)
	}
	return inserted, nil
}

// latestPerGPU returns one entry for each GPU, the newest, in UUID order. It
// does not change its argument.
func latestPerGPU(gpus []GPU) []GPU {
	sorted := slices.Clone(gpus)
	slices.SortFunc(sorted, func(a, b GPU) int {
		if c := strings.Compare(a.UUID, b.UUID); c != 0 {
			return c
		}
		return b.SeenAt.Compare(a.SeenAt) // newest first, so Compact keeps it
	})
	return slices.CompactFunc(sorted, func(a, b GPU) bool { return a.UUID == b.UUID })
}

// gpuColumns returns the arguments of upsertGPUs: one array per column.
func gpuColumns(gpus []GPU) []any {
	n := len(gpus)
	var (
		uuid, device, model, host, driver = make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n)
		index                             = make([]int16, 0, n)
		seen                              = make([]time.Time, 0, n)
	)
	for _, g := range gpus {
		uuid, index, device = append(uuid, g.UUID), append(index, g.Index), append(device, g.Device)
		model, host, driver = append(model, g.ModelName), append(host, g.Hostname), append(driver, g.DriverVersion)
		seen = append(seen, g.SeenAt)
	}
	return []any{uuid, index, device, model, host, driver, seen}
}

// readingColumns returns the arguments of insertReadings: one array per column.
func readingColumns(readings []Reading) []any {
	n := len(readings)
	var (
		gpu, metric, namespace, pod, container = make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n)
		ts                                     = make([]time.Time, 0, n)
		value                                  = make([]float64, 0, n)
	)
	for _, r := range readings {
		gpu, ts, metric = append(gpu, r.GPUUUID), append(ts, r.Timestamp), append(metric, r.MetricName)
		value, namespace, pod = append(value, r.Value), append(namespace, r.Namespace), append(pod, r.Pod)
		container = append(container, r.Container)
	}
	return []any{gpu, ts, metric, value, namespace, pod, container}
}
