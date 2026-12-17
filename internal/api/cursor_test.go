package api

import (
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
	enc := func(s string) string { return encodeGPUCursor(s) } // any text, encoded the same way
	for name, c := range map[string]string{
		"not base64":         "!!!",
		"no separator":       enc("1234"),
		"empty metric":       enc("1234|"),
		"time is not number": enc("soon|M"),
		"time too large":     enc("99999999999999999999|M"),
	} {
		_, err := decodeReadingCursor(c)
		assert.ErrorIs(t, err, errBadCursor, name)
	}
	_, err := decodeGPUCursor("!!!")
	assert.ErrorIs(t, err, errBadCursor)
	_, err = decodeGPUCursor("AA")
	assert.NoError(t, err, "any non-empty text is a possible UUID")
}
