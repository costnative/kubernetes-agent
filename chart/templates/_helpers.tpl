{{/*
Expand the name of the chart.
*/}}
{{- define "costnative-agent.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "costnative-agent.fullname" -}}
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
{{- define "costnative-agent.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "costnative-agent.labels" -}}
helm.sh/chart: {{ include "costnative-agent.chart" . }}
{{ include "costnative-agent.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "costnative-agent.selectorLabels" -}}
app.kubernetes.io/name: {{ include "costnative-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "costnative-agent.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "costnative-agent.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
The account kubelets see: the agent mints a short-lived token for it and sends only that to each
kubelet, so a kubelet it cannot verify gets no more than node metrics.
*/}}
{{- define "costnative-agent.kubeletServiceAccountName" -}}
{{- printf "%s-kubelet" (include "costnative-agent.fullname" .) -}}
{{- end }}

{{/*
The Secret holding the token: the named one, or the chart's own when clusterToken is set.
*/}}
{{- define "costnative-agent.secretName" -}}
{{- if .Values.existingSecret.name -}}
{{- .Values.existingSecret.name -}}
{{- else if .Values.clusterToken -}}
{{- include "costnative-agent.fullname" . -}}
{{- else -}}
{{- required "set clusterToken, or existingSecret.name for an existing Secret holding the token" "" -}}
{{- end -}}
{{- end }}

{{- define "costnative-agent.secretKey" -}}
{{- if .Values.existingSecret.name -}}
{{- .Values.existingSecret.key | default "token" -}}
{{- else -}}
token
{{- end -}}
{{- end }}

{{/*
The claim the pod mounts when persistence is on: the named one, or the chart's own.
*/}}
{{- define "costnative-agent.claimName" -}}
{{- default (include "costnative-agent.fullname" .) .Values.persistence.existingClaim -}}
{{- end }}
