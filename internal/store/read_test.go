package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadingsSQLAddsOnlyTheConditionsAsked(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	key := &ReadingKey{Timestamp: start.Add(time.Minute), MetricName: "M"}

	tests := []struct {
		name     string
		q        ReadingsQuery
		wantSQL  string
		wantArgs []any
	}{
		{
			name:     "no bounds",
			q:        ReadingsQuery{GPUUUID: "g", Limit: 5},
			wantSQL:  "WHERE gpu_uuid = $1 ORDER BY ts, metric_name LIMIT $2",
			wantArgs: []any{"g", 6},
		},
		{
			name:     "start and end",
			q:        ReadingsQuery{GPUUUID: "g", Start: &start, End: &end, Limit: 5},
			wantSQL:  "WHERE gpu_uuid = $1 AND ts >= $2 AND ts <= $3 ORDER BY ts, metric_name LIMIT $4",
			wantArgs: []any{"g", start, end, 6},
		},
		{
			name:     "a cursor replaces the start bound",
			q:        ReadingsQuery{GPUUUID: "g", Start: &start, End: &end, After: key, Limit: 5},
			wantSQL:  "WHERE gpu_uuid = $1 AND (ts, metric_name) > ($2, $3) AND ts <= $4 ORDER BY ts, metric_name LIMIT $5",
			wantArgs: []any{"g", key.Timestamp, "M", end, 6},
		},
		{
			name:     "a cursor without an end",
			q:        ReadingsQuery{GPUUUID: "g", After: key, Limit: 1},
			wantSQL:  "WHERE gpu_uuid = $1 AND (ts, metric_name) > ($2, $3) ORDER BY ts, metric_name LIMIT $4",
			wantArgs: []any{"g", key.Timestamp, "M", 2},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sql, args := readingsSQL(tc.q)
			assert.Contains(t, sql, tc.wantSQL)
			assert.Equal(t, tc.wantArgs, args)
		})
	}
}

func TestPageSizeIsCheckedBeforeTheDatabaseIsUsed(t *testing.T) {
	db := &TelemetryDB{} // no pool: a query would panic
	for _, limit := range []int{0, -1, MaxPageSize + 1} {
		_, err := db.ListGPUs(context.Background(), "", limit)
		require.Error(t, err, "limit %d", limit)
		_, err = db.ReadReadings(context.Background(), ReadingsQuery{GPUUUID: "g", Limit: limit})
		require.Error(t, err, "limit %d", limit)
	}
}
