package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// DeleteReadingsBefore deletes every reading older than cutoff and returns how
// many it removed. GPUs are kept, so a GPU stays in the list after its
// readings expire.
//
// It works one GPU at a time. That uses the table's primary key, so no extra
// index is needed, and keeps each transaction small. A GPU that fails is
// skipped and the rest carry on; the errors come back together, so the caller
// can report a failed run. Running it again picks up what is left.
func (db *TelemetryDB) DeleteReadingsBefore(ctx context.Context, cutoff time.Time) (deleted int64, err error) {
	rows, err := db.pool.Query(ctx, `SELECT uuid FROM gpus ORDER BY uuid`)
	if err != nil {
		return 0, fmt.Errorf("store: list GPUs: %w", err)
	}
	uuids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("store: list GPUs: %w", err)
	}
	var errs []error
	for _, uuid := range uuids {
		if ctx.Err() != nil {
			return deleted, errors.Join(append(errs, ctx.Err())...)
		}
		tag, err := db.pool.Exec(ctx, `DELETE FROM telemetry WHERE gpu_uuid = $1 AND ts < $2`, uuid, cutoff)
		if err != nil {
			errs = append(errs, fmt.Errorf("store: delete readings of %s: %w", uuid, err))
			continue
		}
		deleted += tag.RowsAffected()
	}
	return deleted, errors.Join(errs...)
}
