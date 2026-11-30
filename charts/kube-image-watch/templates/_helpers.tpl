{{/*
Expand the name of the chart.
*/}}
{{- define "kube-image-watch.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "kube-image-watch.fullname" -}}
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
{{- define "kube-image-watch.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "kube-image-watch.labels" -}}
helm.sh/chart: {{ include "kube-image-watch.chart" . }}
{{ include "kube-image-watch.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "kube-image-watch.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kube-image-watch.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "kube-image-watch.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kube-image-watch.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Resolve the Secret name holding Feishu webhook credentials
*/}}
{{- define "kube-image-watch.feishuSecretName" -}}
{{- if .Values.feishu.existingSecret }}
{{- .Values.feishu.existingSecret }}
{{- else }}
{{- printf "%s-feishu" (include "kube-image-watch.fullname" .) }}
{{- end }}
{{- end }}

{{/*
Return "true" when a Feishu signing secret is configured (either via managed feishu.secret
or via existingSecret with a non-empty feishu.secretKey).
*/}}
{{- define "kube-image-watch.hasFeishuSecret" -}}
{{- if .Values.feishu.existingSecret -}}
  {{- if .Values.feishu.secretKey -}}true{{- end -}}
{{- else -}}
  {{- if and .Values.feishu.webhookURL .Values.feishu.secret -}}true{{- end -}}
{{- end -}}
{{- end }}

{{/*
Collect unique, sorted workload target namespaces for read-only workload RBAC
*/}}
{{- define "kube-image-watch.workloadNamespaces" -}}
{{- $namespaces := list -}}
{{- range .Values.config.targets -}}
  {{- if .namespace -}}
    {{- $namespaces = append $namespaces (trim .namespace) -}}
  {{- end -}}
{{- end -}}
{{- range .Values.rbac.additionalNamespaces -}}
  {{- if . -}}
    {{- $namespaces = append $namespaces (trim .) -}}
  {{- end -}}
{{- end -}}
{{- $namespaces = $namespaces | uniq | sortAlpha -}}
{{- join "\n" $namespaces -}}
{{- end }}

{{/*
Collect unique, sorted Helm target namespaces for read-only Helm release Secret RBAC
*/}}
{{- define "kube-image-watch.helmNamespaces" -}}
{{- $namespaces := list -}}
{{- range .Values.config.helmTargets -}}
  {{- if .namespace -}}
    {{- $namespaces = append $namespaces (trim .namespace) -}}
  {{- end -}}
{{- end -}}
{{- $namespaces = $namespaces | uniq | sortAlpha -}}
{{- join "\n" $namespaces -}}
{{- end }}

{{/*
Collect unique, sorted union of all watched namespaces (workloads + Helm releases)
*/}}
{{- define "kube-image-watch.targetNamespaces" -}}
{{- $namespaces := list -}}
{{- range .Values.config.targets -}}
  {{- if .namespace -}}
    {{- $namespaces = append $namespaces (trim .namespace) -}}
  {{- end -}}
{{- end -}}
{{- range .Values.config.helmTargets -}}
  {{- if .namespace -}}
    {{- $namespaces = append $namespaces (trim .namespace) -}}
  {{- end -}}
{{- end -}}
{{- range .Values.rbac.additionalNamespaces -}}
  {{- if . -}}
    {{- $namespaces = append $namespaces (trim .) -}}
  {{- end -}}
{{- end -}}
{{- $namespaces = $namespaces | uniq | sortAlpha -}}
{{- join "\n" $namespaces -}}
{{- end }}
