package api

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gputelemetry/internal/store"
)

func TestReadingCursorSurvivesTheRoundTrip(t *testing.T) {
	at := time.Date(2025, 7, 18, 20, 42, 3, 123456000, time.UTC)
	for _, metric := range []string{"DCGM_FI_DEV_GPU_UTIL", "with|a|bar", "ünïcode", " "} {
		in := store.ReadingKey{Timestamp: at, MetricName: metric}
		out, err := decodeReadingCursor(encodeReadingCursor(in))
		require.NoError(t, err, metric)
		assert.Equal(t, in, *out, metric)
	}
}

func TestGPUCursorSurvivesTheRoundTrip(t *testing.T) {
	got, err := decodeGPUCursor(encodeGPUCursor("GPU-5fd4f087"))
	require.NoError(t, err)
	assert.Equal(t, "GPU-5fd4f087", got)
}

func TestNoCursorMeansTheStart(t *testing.T) {
	after, err := decodeGPUCursor("")
	require.NoError(t, err)
	assert.Empty(t, after)
	key, err := decodeReadingCursor("")
	require.NoError(t, err)
	assert.Nil(t, key)
}

func TestBadCursorsAreRefused(t *testing.T) {
	enc := encodeGPUCursor // any text, encoded the same way
	for name, c := range map[string]string{
		"not base64":         "!!!",
		"no separator":       enc("1234"),
		"empty metric":       enc("1234|"),
		"time is not number": enc("soon|M"),
		"time too large":     enc("99999999999999999999|M"),
		"time after 9999":    enc("900000000000000000|M"),
		"time before year 1": enc("-62135596800000001|M"),
		"NUL in metric":      enc("1234|M\x00"),
		"metric not UTF-8":   enc("1234|M\xff"),
		"metric too long":    enc("1234|" + strings.Repeat("m", 257)),
	} {
		_, err := decodeReadingCursor(c)
		assert.ErrorIs(t, err, errBadCursor, name)
	}
	_, err := decodeGPUCursor("!!!")
	assert.ErrorIs(t, err, errBadCursor)
	_, err = decodeGPUCursor("QQ")
	assert.NoError(t, err, "any non-empty text is a possible UUID")
	for name, uuid := range map[string]string{"NUL": "GPU\x00", "not UTF-8": "GPU-\xff", "too long": strings.Repeat("u", 257)} {
		_, err = decodeGPUCursor(enc(uuid))
		assert.ErrorIs(t, err, errBadCursor, name)
	}
}
