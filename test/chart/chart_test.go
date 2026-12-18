// Package chart_test checks the Helm chart against the rest of the project:
// that the flags and environment variables it sets exist in the real
// binaries, that its Services reach its pods, and that every pod follows the
// security rules of docs/deployment.md. It renders the chart with helm, so
// the tests are skipped when helm is not installed.
package chart_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

const chartDir = "../../deploy/helm/gpu-telemetry"

// binDir holds the binaries built from cmd/, so their real flags can be read.
var binDir string

func TestMain(m *testing.M) {
	code := func() int {
		if _, err := exec.LookPath("helm"); err != nil {
			return m.Run() // every test skips itself
		}
		dir, err := os.MkdirTemp("", "chart-test-bin")
		if err != nil {
			panic(err)
		}
		defer func() { _ = os.RemoveAll(dir) }()
		build := exec.Command("go", "build", "-o", dir, "../../cmd/...")
		if out, err := build.CombinedOutput(); err != nil {
			panic("build binaries: " + err.Error() + "\n" + string(out))
		}
		binDir = dir
		return m.Run()
	}()
	os.Exit(code)
}

// The parts of a Kubernetes object that the tests look at.
type object struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name   string            `yaml:"name"`
		Labels map[string]string `yaml:"labels"`
	} `yaml:"metadata"`
	Data       map[string]string `yaml:"data"`
	StringData map[string]string `yaml:"stringData"`
	Spec       struct {
		Replicas  int                     `yaml:"replicas"`
		ClusterIP string                  `yaml:"clusterIP"`
		Selector  yaml.Node               `yaml:"selector"`
		Ports     []struct{ Name string } `yaml:"ports"`
		Template  podTemplate             `yaml:"template"`
		Job       struct {
			Spec struct {
				Template podTemplate `yaml:"template"`
			} `yaml:"spec"`
		} `yaml:"jobTemplate"`
		Ingress []struct {
			Ports []struct{ Port int } `yaml:"ports"`
			From  []struct {
				PodSelector struct {
					MatchLabels map[string]string `yaml:"matchLabels"`
				} `yaml:"podSelector"`
			} `yaml:"from"`
		} `yaml:"ingress"`
		VolumeClaimTemplates []struct {
			Metadata struct{ Name string } `yaml:"metadata"`
			Spec     struct {
				Resources struct {
					Requests map[string]string `yaml:"requests"`
				} `yaml:"resources"`
			} `yaml:"spec"`
		} `yaml:"volumeClaimTemplates"`
	} `yaml:"spec"`
	raw string
}

type podTemplate struct {
	Metadata struct {
		Labels map[string]string `yaml:"labels"`
	} `yaml:"metadata"`
	Spec podSpec `yaml:"spec"`
}

type podSpec struct {
	TerminationGracePeriodSeconds int            `yaml:"terminationGracePeriodSeconds"`
	SecurityContext               map[string]any `yaml:"securityContext"`
	InitContainers                []container    `yaml:"initContainers"`
	Containers                    []container    `yaml:"containers"`
}

type container struct {
	Name            string                       `yaml:"name"`
	Image           string                       `yaml:"image"`
	Args            []string                     `yaml:"args"`
	Command         []string                     `yaml:"command"`
	Env             []envVar                     `yaml:"env"`
	Resources       map[string]map[string]string `yaml:"resources"`
	SecurityContext map[string]any               `yaml:"securityContext"`
	Probes          struct{}                     `yaml:"-"`
	ReadinessProbe  map[string]any               `yaml:"readinessProbe"`
	LivenessProbe   map[string]any               `yaml:"livenessProbe"`
	Lifecycle       struct {
		PreStop struct {
			Sleep struct {
				Seconds int `yaml:"seconds"`
			} `yaml:"sleep"`
		} `yaml:"preStop"`
	} `yaml:"lifecycle"`
}

type envVar struct {
	Name      string         `yaml:"name"`
	Value     string         `yaml:"value"`
	ValueFrom map[string]any `yaml:"valueFrom"`
}

// pod returns the pod template of a workload, or nil for other kinds.
func (o object) pod() *podTemplate {
	switch o.Kind {
	case "Deployment", "StatefulSet", "Job":
		return &o.Spec.Template
	case "CronJob":
		return &o.Spec.Job.Spec.Template
	}
	return nil
}

// render runs "helm template" and returns its objects.
func render(t *testing.T, sets ...string) []object {
	t.Helper()
	if binDir == "" {
		t.Skip("helm is not installed")
	}
	args := []string{"template", "telemetry", chartDir, "-f", filepath.Join(chartDir, "values-kind.yaml"), "--set", "image.tag=test"}
	for _, s := range sets {
		args = append(args, "--set", s)
	}
	var out, errOut bytes.Buffer
	cmd := exec.Command("helm", args...)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	require.NoError(t, cmd.Run(), errOut.String())

	var objects []object
	dec := yaml.NewDecoder(&out)
	for {
		var o object
		var n yaml.Node
		err := dec.Decode(&n)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if n.Kind == 0 {
			continue
		}
		require.NoError(t, n.Decode(&o))
		raw, err := yaml.Marshal(&n)
		require.NoError(t, err)
		o.raw = string(raw)
		objects = append(objects, o)
	}
	return objects
}

// flagsOf returns the flags that a binary accepts, with their defaults, read
// from its own usage text.
func flagsOf(t *testing.T, component string) map[string]string {
	t.Helper()
	cmd := exec.Command(filepath.Join(binDir, component), "-h")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	_ = cmd.Run() // -h exits with 0 or 2, depending on the binary
	flags := map[string]string{}
	lines := strings.Split(out.String(), "\n")
	for i, l := range lines {
		m := regexp.MustCompile(`^\s+-([a-z][a-z-]*)( \S+)?$`).FindStringSubmatch(l)
		if m == nil {
			continue
		}
		def := ""
		if i+1 < len(lines) {
			if d := regexp.MustCompile(`\(default ([^)]*)\)`).FindStringSubmatch(lines[i+1]); d != nil {
				def = strings.Trim(d[1], `"`)
			}
		}
		flags[m[1]] = def
	}
	require.NotEmpty(t, flags, "no flags found in the usage of %s:\n%s", component, out.String())
	return flags
}

// component returns the name of one of this project's images ("broker"), or
// "" for any other image.
func component(image string) string {
	m := regexp.MustCompile(`^gpu-telemetry/([a-z]+):test$`).FindStringSubmatch(image)
	if m == nil {
		return ""
	}
	return m[1]
}

func workloads(objects []object) (out []object) {
	for _, o := range objects {
		if o.pod() != nil {
			out = append(out, o)
		}
	}
	return out
}

func TestRenderedChartHasEveryPart(t *testing.T) {
	kinds := map[string][]string{}
	for _, o := range render(t) {
		kinds[o.Kind] = append(kinds[o.Kind], o.Metadata.Name)
	}
	assert.ElementsMatch(t, []string{"telemetry-broker", "telemetry-postgres"}, kinds["StatefulSet"])
	assert.ElementsMatch(t, []string{"telemetry-collector", "telemetry-gateway", "telemetry-streamer"}, kinds["Deployment"])
	assert.Equal(t, []string{"telemetry-retention"}, kinds["CronJob"])
	assert.Equal(t, []string{"telemetry-migrate-1"}, kinds["Job"])
	assert.Equal(t, []string{"telemetry-database"}, kinds["Secret"])
	assert.ElementsMatch(t, []string{"telemetry-broker", "telemetry-gateway", "telemetry-postgres", "telemetry-streamer"}, kinds["Service"])
	assert.ElementsMatch(t, []string{"telemetry-broker", "telemetry-postgres"}, kinds["NetworkPolicy"])
}

// The broker and PostgreSQL have no passwords on the wire protocol the brokers
// speak, so the network policies are the guard: only the listed components may
// reach the data ports, and they can be switched off for a cluster that does
// not enforce them.
func TestNetworkPoliciesAdmitOnlyTheComponentsThatNeedThePort(t *testing.T) {
	fromComponents := func(o object, port int) (components []string, found bool) {
		for _, rule := range o.Spec.Ingress {
			for _, p := range rule.Ports {
				if p.Port != port {
					continue
				}
				found = true
				for _, f := range rule.From {
					components = append(components, f.PodSelector.MatchLabels["app.kubernetes.io/component"])
				}
			}
		}
		return components, found
	}
	policies := map[string]object{}
	for _, o := range render(t) {
		if o.Kind == "NetworkPolicy" {
			policies[o.Metadata.Name] = o
		}
	}
	got, ok := fromComponents(policies["telemetry-broker"], 9000)
	assert.True(t, ok)
	assert.ElementsMatch(t, []string{"streamer", "collector"}, got)
	got, ok = fromComponents(policies["telemetry-postgres"], 5432)
	assert.True(t, ok)
	assert.ElementsMatch(t, []string{"collector", "gateway", "migrate", "retention"}, got)

	for _, o := range render(t, "networkPolicy.enabled=false") {
		assert.NotEqual(t, "NetworkPolicy", o.Kind)
	}
}

// Without GOMEMLIMIT the Go runtime collects garbage only when the heap doubles,
// which can pass the container's limit and get the pod killed. It is 90% of the limit.
func TestLongRunningGoComponentsSetTheirMemoryLimit(t *testing.T) {
	want := map[string]string{ // Deployment or StatefulSet -> GOMEMLIMIT, from the default limits
		"telemetry-broker": "460MiB", "telemetry-collector": "230MiB",
		"telemetry-gateway": "230MiB", "telemetry-streamer": "230MiB",
	}
	got := map[string]string{}
	for _, o := range render(t) {
		if _, ok := want[o.Metadata.Name]; !ok || o.pod() == nil {
			continue
		}
		for _, e := range o.pod().Spec.Containers[0].Env {
			if e.Name == "GOMEMLIMIT" {
				got[o.Metadata.Name] = e.Value
			}
		}
	}
	assert.Equal(t, want, got)

	for _, o := range render(t, "gateway.resources.limits.memory=1Gi") {
		if o.Metadata.Name == "telemetry-gateway" && o.Kind == "Deployment" {
			var limit string
			for _, e := range o.pod().Spec.Containers[0].Env {
				if e.Name == "GOMEMLIMIT" {
					limit = e.Value
				}
			}
			assert.Equal(t, "921MiB", limit)
		}
	}
}

// Every flag and environment variable the chart sets must exist in the real
// binary, and a number must be written the way the flag reads it.
func TestChartSettingsMatchTheBinaries(t *testing.T) {
	exponent := regexp.MustCompile(`=\d+(\.\d+)?e[+-]?\d+$`)
	checked := 0
	for _, o := range workloads(render(t)) {
		for _, c := range o.pod().Spec.Containers {
			comp := component(c.Image)
			if comp == "" {
				continue
			}
			flags := flagsOf(t, comp)
			for _, a := range c.Args {
				name, _, _ := strings.Cut(strings.TrimPrefix(a, "-"), "=")
				assert.Contains(t, flags, name, "%s: the %s binary has no flag -%s", o.Metadata.Name, comp, name)
				assert.False(t, exponent.MatchString(a), "%s: %s is written as a floating point number", o.Metadata.Name, a)
				checked++
			}
			for _, e := range c.Env {
				if e.Name == "GOMEMLIMIT" {
					continue // read by the Go runtime, not by a flag
				}
				// The binaries read PREFIX_FLAG_NAME, where PREFIX is the
				// component's own name, except the broker's.
				prefix := strings.ToUpper(comp) + "_"
				if comp == "broker" {
					prefix = "MQ_BROKER_"
				}
				require.True(t, strings.HasPrefix(e.Name, prefix), "%s: %s does not start with %s", o.Metadata.Name, e.Name, prefix)
				name := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(e.Name, prefix), "_", "-"))
				assert.Contains(t, flags, name, "%s: environment variable %s has no flag -%s", o.Metadata.Name, e.Name, name)
				checked++
			}
		}
	}
	assert.Greater(t, checked, 15, "the test looked at the settings of every component")
}

// Every component's required settings are given, so that no pod stops at once
// with "is required".
func TestEveryComponentGetsTheSettingsItRequires(t *testing.T) {
	want := map[string][]string{
		"broker":    {"-data-dir"},
		"collector": {"-broker-dns", "COLLECTOR_DATABASE_URL"},
		"streamer":  {"-recording", "-peer-dns", "-broker-dns", "STREAMER_SELF_ID"},
		"gateway":   {"GATEWAY_DATABASE_URL"},
		"migrate":   {"MIGRATE_DATABASE_URL"},
		"retention": {"RETENTION_DATABASE_URL"},
	}
	seen := map[string]bool{}
	for _, o := range workloads(render(t)) {
		for _, c := range o.pod().Spec.Containers {
			comp := component(c.Image)
			if comp == "" {
				continue
			}
			seen[comp] = true
			given := map[string]bool{}
			for _, a := range c.Args {
				name, _, _ := strings.Cut(a, "=")
				given[name] = true
			}
			for _, e := range c.Env {
				given[e.Name] = true
			}
			for _, w := range want[comp] {
				assert.True(t, given[w], "%s does not set %s", comp, w)
			}
		}
	}
	assert.Len(t, seen, len(want), "every component is deployed")
}

// The names that components use to find each other must be Services of the chart.
func TestServiceNamesInArgumentsExist(t *testing.T) {
	objects := render(t)
	headless := map[string]bool{}
	for _, o := range objects {
		if o.Kind == "Service" && o.Spec.ClusterIP == "None" {
			headless[o.Metadata.Name] = true
		}
	}
	require.Contains(t, headless, "telemetry-broker")
	require.Contains(t, headless, "telemetry-streamer")
	found := 0
	for _, o := range workloads(objects) {
		for _, c := range o.pod().Spec.Containers {
			for _, a := range c.Args {
				if name, value, ok := strings.Cut(a, "="); ok && strings.HasSuffix(name, "-dns") {
					assert.True(t, headless[value], "%s: %s names no headless Service", o.Metadata.Name, a)
					found++
				}
			}
		}
	}
	assert.Equal(t, 3, found, "collector and streamer find brokers, the streamer finds its peers")
}

// A Service must select pods that exist, and each selector label must be on the pod.
func TestServicesSelectThePodsOfTheirComponent(t *testing.T) {
	objects := render(t)
	for _, svc := range objects {
		if svc.Kind != "Service" {
			continue
		}
		var selector map[string]string
		require.NoError(t, svc.Spec.Selector.Decode(&selector))
		matches := 0
		for _, w := range workloads(objects) {
			ok := true
			for k, v := range selector {
				ok = ok && w.pod().Metadata.Labels[k] == v
			}
			if ok {
				matches++
			}
		}
		// The migrate Job's pod has its own component label, so exactly one workload matches.
		assert.Equal(t, 1, matches, "Service %s selects %v", svc.Metadata.Name, selector)
	}
}

// Rules every pod follows (docs/deployment.md, Security).
func TestEveryPodFollowsTheSecurityRules(t *testing.T) {
	for _, o := range workloads(render(t)) {
		spec := o.pod().Spec
		assert.Equal(t, true, spec.SecurityContext["runAsNonRoot"], "%s runs as root", o.Metadata.Name)
		assert.Equal(t, map[string]any{"type": "RuntimeDefault"}, spec.SecurityContext["seccompProfile"], o.Metadata.Name)
		for _, c := range append(append([]container{}, spec.InitContainers...), spec.Containers...) {
			id := o.Metadata.Name + "/" + c.Name
			assert.Equal(t, false, c.SecurityContext["allowPrivilegeEscalation"], id)
			assert.Equal(t, map[string]any{"drop": []any{"ALL"}}, c.SecurityContext["capabilities"], id)
			if o.Metadata.Name != "telemetry-postgres" { // PostgreSQL writes its socket and pid files
				assert.Equal(t, true, c.SecurityContext["readOnlyRootFilesystem"], "%s has a writable root file system", id)
			}
			assert.NotEmpty(t, c.Resources["requests"]["memory"], "%s has no memory request", id)
			assert.NotEmpty(t, c.Resources["limits"]["memory"], "%s has no memory limit", id)
		}
	}
}

func TestLongRunningPodsHaveProbes(t *testing.T) {
	for _, o := range workloads(render(t)) {
		if o.Kind == "Job" || o.Kind == "CronJob" || o.Metadata.Name == "telemetry-postgres" {
			continue
		}
		for _, c := range o.pod().Spec.Containers {
			assert.NotNil(t, c.LivenessProbe, "%s/%s", o.Metadata.Name, c.Name)
			assert.NotNil(t, c.ReadinessProbe, "%s/%s", o.Metadata.Name, c.Name)
		}
	}
}

// Passwords are made at install, so each render has its own. None of them may
// appear anywhere except the Secret that holds them, and the URLs may be
// delivered only through that Secret.
// The PostgreSQL pod reads its passwords from files of the Secret, so they are
// not in the environment of a server that runs for months.
func TestPostgresGetsItsPasswordsAsFilesNotEnvironmentVariables(t *testing.T) {
	for _, o := range render(t) {
		if o.Metadata.Name != "telemetry-postgres" || o.Kind != "StatefulSet" {
			continue
		}
		for _, e := range o.pod().Spec.Containers[0].Env {
			assert.Nil(t, e.ValueFrom["secretKeyRef"], "%s takes a value from a Secret: it would be in the environment", e.Name)
			if e.Name == "POSTGRES_PASSWORD_FILE" {
				assert.Equal(t, "/etc/database-secrets/postgres-password", e.Value)
			} else {
				assert.NotContains(t, e.Name, "_PASSWORD", "%s: a password in the environment", e.Name)
			}
		}
		for _, who := range []string{"postgres", "migrate", "collector", "gateway", "retention"} {
			assert.Contains(t, o.raw, "path: "+who+"-password", "the %s password is mounted as a file", who)
		}
		return
	}
	t.Fatal("no PostgreSQL StatefulSet")
}

// A Secret made by hand replaces the chart's own, for renders that cannot ask
// the cluster for the passwords the chart made before.
func TestAnExistingSecretReplacesTheOneTheChartMakes(t *testing.T) {
	uses := 0
	for _, o := range render(t, "database.existingSecret=my-passwords") {
		assert.NotEqual(t, "Secret", o.Kind, "the chart must not make a Secret of its own")
		assert.NotContains(t, o.raw, "telemetry-database", "%s %s still names the chart's own Secret", o.Kind, o.Metadata.Name)
		uses += strings.Count(o.raw, "my-passwords")
	}
	assert.GreaterOrEqual(t, uses, 6, "the PostgreSQL pod, the collectors, the gateway and the jobs use the named Secret")
}

func TestPasswordsAreOnlyInTheSecret(t *testing.T) {
	objects := render(t)
	var passwords []string
	for _, o := range objects {
		if o.Kind != "Secret" {
			continue
		}
		for k, v := range o.StringData {
			if strings.HasSuffix(k, "-password") {
				require.GreaterOrEqual(t, len(v), 32, k)
				passwords = append(passwords, v)
			}
		}
	}
	require.Len(t, passwords, 5)
	assert.Len(t, unique(passwords), 5, "every database user has its own password")
	for _, o := range objects {
		if o.Kind == "Secret" {
			continue
		}
		for _, p := range passwords {
			assert.NotContains(t, o.raw, p, "a password is in %s %s", o.Kind, o.Metadata.Name)
		}
		assert.NotContains(t, o.raw, "postgres://", "%s %s holds a database URL", o.Kind, o.Metadata.Name)
	}
}

func unique(in []string) map[string]bool {
	m := map[string]bool{}
	for _, s := range in {
		m[s] = true
	}
	return m
}

// A broker's disk limit must leave room on its volume for the checkpoint and
// the dead-letter log (64 MiB by default), or a full broker would fail on disk
// instead of refusing publishes.
func TestBrokerVolumeIsLargerThanItsDiskLimit(t *testing.T) {
	for _, o := range render(t) {
		if o.Metadata.Name != "telemetry-broker" || o.Kind != "StatefulSet" {
			continue
		}
		var limit int64
		for _, a := range o.Spec.Template.Spec.Containers[0].Args {
			if v, ok := strings.CutPrefix(a, "-max-bytes="); ok {
				n, err := strconv.ParseInt(v, 10, 64)
				require.NoError(t, err)
				limit = n
			}
		}
		require.NotZero(t, limit, "the disk limit is set")
		size := o.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests["storage"]
		require.True(t, strings.HasSuffix(size, "Gi"), size)
		gib, err := strconv.ParseInt(strings.TrimSuffix(size, "Gi"), 10, 64)
		require.NoError(t, err)
		assert.Greater(t, gib<<30, limit+64<<20, "the volume %s must hold the limit and the dead-letter log", size)
	}
}

// A broker needs the time of its own shutdown, and then some.
func TestBrokerIsGivenLongerThanItsShutdownToStop(t *testing.T) {
	flags := flagsOf(t, "broker")
	shutdown, err := time.ParseDuration(flags["shutdown-timeout"])
	require.NoError(t, err)
	for _, o := range render(t) {
		if o.Metadata.Name == "telemetry-broker" && o.Kind == "StatefulSet" {
			assert.Greater(t, float64(o.Spec.Template.Spec.TerminationGracePeriodSeconds), shutdown.Seconds())
		}
	}
}

// A streamer being removed drains: it keeps sending during a preStop sleep that
// outlasts the DNS cache, and its grace period leaves time after the sleep.
func TestStreamerDrainsBeforeStopping(t *testing.T) {
	for _, sets := range [][]string{nil, {"streamer.drainSeconds=55"}} {
		found := false
		for _, o := range render(t, sets...) {
			if o.Metadata.Name != "telemetry-streamer" || o.Kind != "Deployment" {
				continue
			}
			found = true
			spec := o.pod().Spec
			drain := spec.Containers[0].Lifecycle.PreStop.Sleep.Seconds
			assert.GreaterOrEqual(t, drain, 40, "%v: the drain must outlast the 30 s DNS cache plus a pass", sets)
			assert.Equal(t, drain+10, spec.TerminationGracePeriodSeconds, "%v: the grace period is the drain plus 10 s", sets)
			assert.Contains(t, spec.Containers[0].Args, "-handoff-passes=1", "%v", sets)
		}
		assert.True(t, found)
	}
}

// A gateway being removed keeps serving during a preStop sleep, while the
// Service stops sending it requests, and its grace period leaves the time that
// requests in progress get after the sleep.
func TestGatewayDrainsBeforeStopping(t *testing.T) {
	for _, sets := range [][]string{nil, {"gateway.drainSeconds=12"}} {
		found := false
		for _, o := range render(t, sets...) {
			if o.Metadata.Name != "telemetry-gateway" || o.Kind != "Deployment" {
				continue
			}
			found = true
			spec := o.pod().Spec
			drain := spec.Containers[0].Lifecycle.PreStop.Sleep.Seconds
			assert.Positive(t, drain, "%v", sets)
			assert.Equal(t, drain+25, spec.TerminationGracePeriodSeconds, "%v: the drain plus the 10 s that requests get, with room to spare", sets)
		}
		assert.True(t, found)
	}
}

// The tables are made by the migrate Job, and a collector must wait for them.
func TestCollectorWaitsForTheTables(t *testing.T) {
	for _, o := range render(t) {
		if o.Metadata.Name == "telemetry-collector" {
			require.Len(t, o.Spec.Template.Spec.InitContainers, 1)
			init := o.Spec.Template.Spec.InitContainers[0]
			assert.Equal(t, "wait-for-tables", init.Name)
			// Tables that exist are not enough: migration 00002 skips a role that
			// was not there yet, and a collector without rights would burn attempts.
			assert.Contains(t, strings.Join(init.Command, " "), "has_table_privilege('telemetry', 'INSERT')")
		}
	}
}

func TestReplicaCountsComeFromTheValues(t *testing.T) {
	replicas := map[string]int{}
	for _, o := range render(t, "streamer.replicas=7", "collector.replicas=5", "broker.replicas=4", "gateway.replicas=1") {
		if o.Kind == "Deployment" || o.Kind == "StatefulSet" {
			replicas[o.Metadata.Name] = o.Spec.Replicas
		}
		assert.False(t, o.Kind == "PodDisruptionBudget" && o.Metadata.Name == "telemetry-gateway", "a single gateway needs no disruption budget")
	}
	assert.Equal(t, 7, replicas["telemetry-streamer"])
	assert.Equal(t, 5, replicas["telemetry-collector"])
	assert.Equal(t, 4, replicas["telemetry-broker"])
	assert.Equal(t, 1, replicas["telemetry-gateway"])
}
