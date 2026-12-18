package streamer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const header = "timestamp,metric_name,gpu_id,device,uuid,modelName,Hostname,container,pod,namespace,value,labels_raw\n"

// row builds a recording line. The labels carry the driver version like the real file does.
func row(metric, gpuID, uuid, host, value string) string {
	return `"2025-07-18T20:42:34Z","` + metric + `","` + gpuID + `","nvidia` + gpuID + `","` + uuid + `","NVIDIA H100 80GB HBM3","` + host +
		`","","","","` + value + `","DCGM_FI_DRIVER_VERSION=""535.129.03"",Hostname=""` + host + `"",UUID=""` + uuid + `"""` + "\n"
}

func TestLoadRecordingReadsTheSampleFile(t *testing.T) {
	files, err := filepath.Glob("../../data/*.csv")
	require.NoError(t, err)
	require.NotEmpty(t, files, "the sample recording is part of the repository")
	f, err := os.Open(files[0])
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	rec, err := LoadRecording(f)
	require.NoError(t, err)
	assert.Len(t, rec.GPUs, 247)
	assert.Equal(t, 2470, rec.Readings())
	for _, g := range rec.GPUs {
		assert.Len(t, g.Metrics, 10, g.UUID)
		assert.Equal(t, "NVIDIA H100 80GB HBM3", g.ModelName)
		assert.Equal(t, "535.129.03", g.DriverVersion, "found in the labels")
		assert.NotEmpty(t, g.Hostname)
	}
	first := rec.GPUs[0]
	assert.Equal(t, "GPU-5fd4f087-86f3-7a43-b711-4771313afc50", first.UUID)
	assert.Equal(t, "nvidia0", first.Device)
	assert.Equal(t, "mtv5-dgx1-hgpu-031", first.Hostname)
	assert.Equal(t, MetricValue{Name: "DCGM_FI_DEV_GPU_UTIL", Value: 0}, first.Metrics[0], "workload fields are empty in the sample")
}

func TestLoadRecordingGroupsRowsByGPUWhereverTheyAre(t *testing.T) {
	// Columns in a different order, and the rows of one GPU apart.
	in := "value,uuid,metric_name,gpu_id,device,modelName,Hostname,container,pod,namespace,labels_raw,timestamp\n" +
		"1.5,GPU-a,m1,0,nvidia0,H100,h1,,,,,x\n" +
		"2,GPU-b,m1,1,nvidia1,H100,h1,c,p,ns,,x\n" +
		"3,GPU-a,m2,0,nvidia0,H100,h1,,,,,x\n"
	rec, err := LoadRecording(strings.NewReader(in))
	require.NoError(t, err)
	require.Len(t, rec.GPUs, 2)
	assert.Equal(t, "GPU-a", rec.GPUs[0].UUID, "GPUs keep the order of their first row")
	assert.Equal(t, []MetricValue{{Name: "m1", Value: 1.5}, {Name: "m2", Value: 3}}, rec.GPUs[0].Metrics)
	assert.Equal(t, MetricValue{Name: "m1", Value: 2, Namespace: "ns", Pod: "p", Container: "c"}, rec.GPUs[1].Metrics[0])
	assert.Empty(t, rec.GPUs[0].DriverVersion, "no driver version in the labels")
}

func TestLoadRecordingRefusesAFileThatIsWrong(t *testing.T) {
	good := row("m1", "0", "GPU-a", "h1", "1")
	for name, tc := range map[string]struct{ in, want string }{
		"empty file":        {"", "empty"},
		"no readings":       {header, "no readings"},
		"missing column":    {strings.Replace(header, "uuid,", "", 1) + good, `no "uuid" column`},
		"bad value":         {header + row("m1", "0", "GPU-a", "h1", "lots"), "line 2: value"},
		"bad slot":          {header + row("m1", "-1", "GPU-a", "h1", "1"), "line 2: gpu_id"},
		"metric twice":      {header + good + good, "line 3: m1 appears twice for GPU-a"},
		"GPU changes":       {header + good + row("m2", "0", "GPU-a", "h2", "1"), "line 3: GPU-a has different details"},
		"no uuid":           {header + row("m1", "0", "", "h1", "1"), "line 2: uuid and metric_name"},
		"not UTF-8":         {header + strings.Replace(good, "h1", "h\xff", 1), "UTF-8"},
		"broken CSV":        {header + `"unterminated`, "read recording"},
		"short row":         {header + "a,b\n", "read recording"},
		"second row is bad": {header + good + row("m2", "0", "GPU-a", "h1", "x"), "line 3"},

		// The collector would reject these, so the streamer must not start.
		"no hostname":            {header + row("m1", "0", "GPU-a", "", "1"), "line 2: the collector would reject this reading: hostname is empty"},
		"no device":              {header + strings.Replace(good, `"nvidia0"`, `""`, 1), "device is empty"},
		"no model":               {header + strings.Replace(good, `"NVIDIA H100 80GB HBM3"`, `""`, 1), "model_name is empty"},
		"value is NaN":           {header + row("m1", "0", "GPU-a", "h1", "NaN"), "value is NaN"},
		"value is infinite":      {header + row("m1", "0", "GPU-a", "h1", "+Inf"), "value is +Inf"},
		"GPU index out of range": {header + row("m1", "40000", "GPU-a", "h1", "1"), "gpu_index 40000 is out of range"},
		"hostname too long":      {header + row("m1", "0", "GPU-a", strings.Repeat("h", 257), "1"), "hostname is 257 bytes"},
		"NUL in the hostname":    {header + row("m1", "0", "GPU-a", "h\x00", "1"), "hostname contains a NUL byte"},
		"message ID too long":    {header + row(strings.Repeat("m", 200), "0", strings.Repeat("u", 100), "h1", "1"), "message ID"},
	} {
		t.Run(name, func(t *testing.T) {
			rec, err := LoadRecording(strings.NewReader(tc.in))
			require.Error(t, err)
			assert.Nil(t, rec)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
