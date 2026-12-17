package api

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"gputelemetry/internal/store"
)

// A cursor is a position in a list that a client hands back to get the next
// page. It is opaque to clients (URL-safe base64), so its content can change
// without breaking them, and it holds no secrets: it is only the key of the
// last row of the previous page. A cursor that does not decode is the
// client's mistake, so it is reported as 400.

var errBadCursor = errors.New("cursor is not valid; use the next_cursor of an earlier response")

// encodeGPUCursor continues a GPU list after the given UUID.
func encodeGPUCursor(lastUUID string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(lastUUID))
}

func decodeGPUCursor(c string) (afterUUID string, err error) {
	if c == "" {
		return "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || len(raw) == 0 {
		return "", errBadCursor
	}
	return string(raw), nil
}

// encodeReadingCursor continues a GPU's readings after the given one. The
// form is "<microseconds since 1970>|<metric name>"; the time comes first
// because the metric name may contain any character.
func encodeReadingCursor(k store.ReadingKey) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(k.Timestamp.UnixMicro(), 10) + "|" + k.MetricName))
}

func decodeReadingCursor(c string) (*store.ReadingKey, error) {
	if c == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil {
		return nil, errBadCursor
	}
	micros, metric, ok := strings.Cut(string(raw), "|")
	if !ok || metric == "" {
		return nil, errBadCursor
	}
	n, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return nil, errBadCursor
	}
	return &store.ReadingKey{Timestamp: time.UnixMicro(n).UTC(), MetricName: metric}, nil
}
