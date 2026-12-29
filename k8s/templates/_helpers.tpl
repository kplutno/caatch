{{/*
Expand the name of the chart.
*/}}
{{- define "caatch.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
*/}}
{{- define "caatch.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "caatch.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "caatch.labels" -}}
helm.sh/chart: {{ include "caatch.chart" . }}
{{ include "caatch.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "caatch.selectorLabels" -}}
app.kubernetes.io/name: {{ include "caatch.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Dedicated ServiceAccount name
*/}}
{{- define "caatch.serviceAccountName" -}}
{{- if .Values.serviceAccount.name }}
{{- .Values.serviceAccount.name }}
{{- else }}
{{- include "caatch.fullname" . }}
{{- end }}
{{- end }}

{{/*
Name of the Kubernetes Secret supplying auth and database credentials.
Set backend.auth.existingSecret in staging/prod to use an externally managed Secret
(e.g. External Secrets Operator, SealedSecrets, or Vault).
*/}}
{{- define "caatch.secretName" -}}
{{- if .Values.backend.auth.existingSecret }}
{{- .Values.backend.auth.existingSecret }}
{{- else }}
{{- printf "%s-secrets" (include "caatch.fullname" .) }}
{{- end }}
{{- end }}
