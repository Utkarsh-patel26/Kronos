{{/*
Expand the name of the chart.
*/}}
{{- define "kronos.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this
(by the DNS naming spec).  If the release name already contains the chart name
we skip the duplicate suffix.
*/}}
{{- define "kronos.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Chart label (name + version).
*/}}
{{- define "kronos.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels applied to every resource.
*/}}
{{- define "kronos.labels" -}}
helm.sh/chart: {{ include "kronos.chart" . }}
{{ include "kronos.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels — used in matchLabels and pod selectors.
*/}}
{{- define "kronos.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kronos.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Name of the headless ClusterIP service that drives StatefulSet pod DNS.
  <pod-name>.<headless-svc>.<namespace>.svc.cluster.local
*/}}
{{- define "kronos.headlessServiceName" -}}
{{- printf "%s-headless" (include "kronos.fullname" .) }}
{{- end }}

{{/*
Fully-qualified headless service domain suffix used by the init container.
*/}}
{{- define "kronos.headlessDomain" -}}
{{- printf "%s.%s.svc.cluster.local" (include "kronos.headlessServiceName" .) .Release.Namespace }}
{{- end }}
