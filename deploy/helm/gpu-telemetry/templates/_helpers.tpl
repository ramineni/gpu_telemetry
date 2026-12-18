{{/* Names, labels and security settings shared by every template. */}}

{{/* Prefix of every resource name: the release name. */}}
{{- define "gpu-telemetry.fullname" -}}
{{- .Release.Name | trunc 30 | trimSuffix "-" -}}
{{- end -}}

{{/* The image of a component: call with (dict "root" . "component" "broker"). */}}
{{- define "gpu-telemetry.image" -}}
{{- printf "%s/%s:%s" .root.Values.image.repository .component (default .root.Chart.AppVersion .root.Values.image.tag) -}}
{{- end -}}

{{/* Labels that pick out the pods of one component: call with (dict "root" . "component" "broker"). */}}
{{- define "gpu-telemetry.selectorLabels" -}}
app.kubernetes.io/name: gpu-telemetry
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "gpu-telemetry.labels" -}}
{{ include "gpu-telemetry.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end -}}

{{/* Prometheus finds the admin port of each pod through these annotations. */}}
{{- define "gpu-telemetry.scrapeAnnotations" -}}
prometheus.io/scrape: "true"
prometheus.io/port: "9100"
prometheus.io/path: /metrics
{{- end -}}

{{/* The Secret that holds the database passwords and URLs. */}}
{{- define "gpu-telemetry.secretName" -}}
{{- .Values.database.existingSecret | default (printf "%s-database" (include "gpu-telemetry.fullname" .)) -}}
{{- end -}}

{{/* The pod-level rules every component follows: not root, the runtime's default syscall filter. */}}
{{- define "gpu-telemetry.podSecurity" -}}
runAsNonRoot: true
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/* The container-level rules: no new privileges, no capabilities, a read-only root file system. */}}
{{- define "gpu-telemetry.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{/* The image pull secrets, if any. */}}
{{- define "gpu-telemetry.pullSecrets" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* Reads the admin port the same way in every component. */}}
{{- define "gpu-telemetry.probes" -}}
livenessProbe:
  httpGet: { path: /healthz, port: admin }
  periodSeconds: 10
  failureThreshold: 3
readinessProbe:
  httpGet: { path: /readyz, port: admin }
  periodSeconds: 5
  failureThreshold: 2
{{- end -}}

{{/*
GOMEMLIMIT for a container, 90% of its memory limit, so that the Go runtime
collects garbage before the kernel kills the pod. Call with the limit, for
example "512Mi". It prints nothing for a limit it cannot read (only Mi and Gi
are understood), and then the variable is not set.
*/}}
{{- define "gpu-telemetry.goMemLimit" -}}
{{- $limit := toString . -}}
{{- if hasSuffix "Gi" $limit -}}
{{- printf "%dMiB" (int (mulf (float64 (trimSuffix "Gi" $limit)) 921.6)) -}}
{{- else if hasSuffix "Mi" $limit -}}
{{- printf "%dMiB" (int (mulf (float64 (trimSuffix "Mi" $limit)) 0.9)) -}}
{{- end -}}
{{- end -}}
