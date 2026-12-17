package store

import "time"

// GPU is what the pipeline knows about one GPU. It is saved once per GPU, and
// refreshed as newer readings arrive.
type GPU struct {
	UUID          string    // identifies the GPU, for example "GPU-5fd4f087-..."
	Index         int16     // slot on the host, 0 to 7 in the sample data
	Device        string    // for example "nvidia0"
	ModelName     string    // for example "NVIDIA H100 80GB HBM3"
	Hostname      string    // the machine the GPU is in
	DriverVersion string    // optional; empty means unknown
	SeenAt        time.Time // when a reading from this GPU was taken
}

// Reading is one metric value of one GPU at one time.
//
// GPU, Timestamp and MetricName together identify a reading. Saving the same
// three again changes nothing, which is what makes redelivered messages safe.
type Reading struct {
	GPUUUID    string
	Timestamp  time.Time // the database keeps microseconds
	MetricName string    // for example "DCGM_FI_DEV_GPU_UTIL"
	Value      float64
	Namespace  string // optional workload details; empty means unknown
	Pod        string
	Container  string
}
