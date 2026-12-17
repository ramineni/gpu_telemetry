package config

import (
	"flag"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newFlags() (*flag.FlagSet, *string, *time.Duration) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	url := fs.String("database-url", "default", "")
	wait := fs.Duration("fetch-wait", time.Second, "")
	return fs, url, wait
}

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoadPrefersFlagsOverEnvironmentOverDefaults(t *testing.T) {
	fs, url, wait := newFlags()
	require.NoError(t, Load(fs, "COLLECTOR_", []string{"-fetch-wait=5s"},
		env(map[string]string{"COLLECTOR_DATABASE_URL": "from-env", "COLLECTOR_FETCH_WAIT": "9s"})))
	assert.Equal(t, "from-env", *url, "the environment beats the default")
	assert.Equal(t, 5*time.Second, *wait, "a flag beats the environment")

	fs, url, wait = newFlags()
	require.NoError(t, Load(fs, "COLLECTOR_", nil, env(nil)))
	assert.Equal(t, "default", *url)
	assert.Equal(t, time.Second, *wait)
}

func TestLoadNamesTheBadVariable(t *testing.T) {
	fs, _, _ := newFlags()
	err := Load(fs, "COLLECTOR_", nil, env(map[string]string{"COLLECTOR_FETCH_WAIT": "soon"}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "COLLECTOR_FETCH_WAIT")
}

func TestLoadIgnoresOtherPrefixesAndReportsBadFlags(t *testing.T) {
	fs, url, _ := newFlags()
	require.NoError(t, Load(fs, "COLLECTOR_", nil, env(map[string]string{"STREAMER_DATABASE_URL": "x"})))
	assert.Equal(t, "default", *url)

	fs, _, _ = newFlags()
	assert.Error(t, Load(fs, "COLLECTOR_", []string{"-nope"}, env(nil)))
}
