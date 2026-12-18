package api

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gputelemetry/internal/store"
)

// A cursor is a position in a list that a client hands back to get the next
// page. It is opaque to clients (URL-safe base64), so its content can change
// without breaking them, and it holds no secrets: it is only the key of the
// last row of the previous page. A cursor that does not decode is the
// client's mistake, so it is reported as 400.

var errBadCursor = errors.New("cursor is not valid; use the next_cursor of an earlier response")

// maxTextBytes is the longest GPU UUID or metric name the collector stores
// (internal/collector), so a longer one in a request cannot match anything.
const maxTextBytes = 256

// validText reports whether PostgreSQL can take s as text: valid UTF-8 and no
// NUL byte. Without this check such a value reaches the database, which
// refuses it, and the gateway would report that as the database being down.
func validText(s string) bool {
	return len(s) <= maxTextBytes && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// The earliest and latest times a cursor may hold. They are far wider than any
// reading, and inside what PostgreSQL stores, so a made-up cursor is refused
// here instead of by the database.
var (
	cursorEarliest = time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)
	cursorLatest   = time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)
)

// encodeGPUCursor continues a GPU list after the given UUID.
func encodeGPUCursor(lastUUID string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(lastUUID))
}

func decodeGPUCursor(c string) (afterUUID string, err error) {
	if c == "" {
		return "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || len(raw) == 0 || !validText(string(raw)) {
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
	if !ok || metric == "" || !validText(metric) {
		return nil, errBadCursor
	}
	n, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return nil, errBadCursor
	}
	at := time.UnixMicro(n).UTC()
	if at.Before(cursorEarliest) || at.After(cursorLatest) {
		return nil, errBadCursor
	}
	return &store.ReadingKey{Timestamp: at, MetricName: metric}, nil
}
