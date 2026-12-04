{{/*
Expand the name of the chart.
*/}}
{{- define "wes-work-planning.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "wes-work-planning.fullname" -}}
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
Chart name and version as used by the chart label.
*/}}
{{- define "wes-work-planning.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "wes-work-planning.labels" -}}
helm.sh/chart: {{ include "wes-work-planning.chart" . }}
{{ include "wes-work-planning.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "wes-work-planning.selectorLabels" -}}
app.kubernetes.io/name: {{ include "wes-work-planning.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "wes-work-planning.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "wes-work-planning.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the Secret holding DATABASE_URL, when the chart creates its own.
*/}}
{{- define "wes-work-planning.databaseSecretName" -}}
{{- if .Values.database.existingSecret }}
{{- .Values.database.existingSecret }}
{{- else }}
{{- include "wes-work-planning.fullname" . }}-database
{{- end }}
{{- end }}

{{/*
Postgres and Kafka are the only runtime (ADR-0044). The binaries exit at boot
without DATABASE_URL, KAFKA_BROKERS and a consumer group per Kafka consumer, so
the chart refuses to render without a source for each, naming the value.
*/}}
{{- define "wes-work-planning.requireDatabase" -}}
{{- if not (or .Values.database.url .Values.database.existingSecret) -}}
{{- fail "database.url or database.existingSecret is required: DATABASE_URL is mandatory, this service runs only on a real Postgres (ADR-0044)" -}}
{{- end -}}
{{- end }}

{{/*
kafka.brokers is required (KAFKA_BROKERS) and kafka.enabled=false is refused.
`kafka.enabled: true` is tolerated: warehouse-infra's values still set it.
*/}}
{{- define "wes-work-planning.requireKafka" -}}
{{- if and (hasKey .Values.kafka "enabled") (not .Values.kafka.enabled) -}}
{{- fail "kafka.enabled=false is not supported: this service runs only on a real Kafka (ADR-0044); remove the value (kafka.enabled: true is still tolerated)" -}}
{{- end -}}
{{- $_ := required "kafka.brokers is required (KAFKA_BROKERS): every binary of this chart runs on a real Kafka (ADR-0044)" .Values.kafka.brokers -}}
{{- end }}

{{/*
EVENT_PUBLISHER is kept because warehouse-infra sets it; the only value is kafka.
*/}}
{{- define "wes-work-planning.requireEventPublisher" -}}
{{- if ne (lower (toString .Values.config.eventPublisher)) "kafka" -}}
{{- fail (printf "config.eventPublisher=%q is not supported: this service publishes through the outbox to a real Kafka, the only value is kafka (ADR-0044)" (toString .Values.config.eventPublisher)) -}}
{{- end -}}
{{- if and .Values.mcp.eventPublisher (ne (lower (toString .Values.mcp.eventPublisher)) "kafka") -}}
{{- fail (printf "mcp.eventPublisher=%q is not supported: the only value is kafka (ADR-0044)" (toString .Values.mcp.eventPublisher)) -}}
{{- end -}}
{{- if and .Values.a2a.eventPublisher (ne (lower (toString .Values.a2a.eventPublisher)) "kafka") -}}
{{- fail (printf "a2a.eventPublisher=%q is not supported: the only value is kafka (ADR-0044)" (toString .Values.a2a.eventPublisher)) -}}
{{- end -}}
{{- end }}

{{/*
extraEnv must not turn a Kafka consumer or the publisher off. Only the Kafka
modes are checked. Call with (dict "env" <list> "where" <name>).
*/}}
{{- define "wes-work-planning.requireKafkaEnv" -}}
{{- $where := .where -}}
{{- range .env -}}
{{- if and (hasKey . "value") (has .name (list "PRODUCT_CLASSIFICATION_MODE" "REPLENISHMENT_MODE" "EVENT_PUBLISHER")) -}}
{{- $v := lower (toString .value) -}}
{{- if and (ne $v "") (ne $v "kafka") -}}
{{- fail (printf "%s sets %s=%s: not supported, this service runs only on a real Kafka and the binary rejects it at boot (ADR-0044)" $where .name (toString .value)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
The binary's graceful shutdown (cmd/wes serving.gracefulShutdown) flips
readiness, stops the consumers, drains HTTP and waits for the outbox relay
under a 5s deadline; the readiness probe needs a period to see the flip. Under
20s a SIGKILL can cut that short.
*/}}
{{- define "wes-work-planning.requireGracePeriod" -}}
{{- if lt (int .Values.terminationGracePeriodSeconds) 20 -}}
{{- fail (printf "terminationGracePeriodSeconds is %v, want at least 20: readiness flip + HTTP drain + consumers + outbox relay (ADR-0044)" .Values.terminationGracePeriodSeconds) -}}
{{- end -}}
{{- end }}

{{/*
Fully qualified name of the analytics projector deployment (ADR-0011).
*/}}
{{- define "wes-work-planning.projectorFullname" -}}
{{- include "wes-work-planning.fullname" . }}-projector
{{- end }}

{{/*
Fully qualified name of the analytics reports deployment/service (ADR-0011).
*/}}
{{- define "wes-work-planning.reportsFullname" -}}
{{- include "wes-work-planning.fullname" . }}-reports
{{- end }}

{{/*
Name of the Secret holding the analytics DSNs, when the chart creates its own.
*/}}
{{- define "wes-work-planning.analyticsSecretName" -}}
{{- if .Values.analytics.database.existingSecret }}
{{- .Values.analytics.database.existingSecret }}
{{- else }}
{{- include "wes-work-planning.fullname" . }}-analytics
{{- end }}
{{- end }}

{{/*
Fully qualified name of the MCP server deployment/service (ADR-0008).
*/}}
{{- define "wes-work-planning.mcpFullname" -}}
{{- include "wes-work-planning.fullname" . }}-mcp
{{- end }}

{{/*
Fully qualified name of the frontend Module Federation remote deployment/service.

The remote is served by its own nginx pod and reached through warehouse-infra's
Nginx web gateway at /mfes/wes-work-planning/. It is deliberately a separate
workload from the API: Kong never routes to it, and the OLTP Service must never
select it.
*/}}
{{- define "wes-work-planning.frontendFullname" -}}
{{- include "wes-work-planning.fullname" . }}-frontend
{{- end }}


{{/*
Comma-joined names of this chart's enabled KongPlugins, for the
konghq.com/plugins annotation on every HTTPRoute this chart renders.
Empty string (annotation omitted) when none are enabled — standalone
installs without Kong are unaffected.
*/}}
{{- define "wes-work-planning.kongPluginNames" -}}
{{- $names := list -}}
{{- range $name, $cfg := .Values.kongPlugins -}}
{{- if $cfg.enabled -}}
{{- $names = append $names (printf "%s-%s" (include "wes-work-planning.fullname" $) $name) -}}
{{- end -}}
{{- end -}}
{{- join "," $names -}}
{{- end -}}

{{/*
Fully qualified name of the A2A agent Deployment/Service (<release>-a2a).
*/}}
{{- define "wes-work-planning.a2aFullname" -}}
{{- include "wes-work-planning.fullname" . }}-a2a
{{- end }}

{{/*
ADR-0052 automation capacity release rule: the two variables every binary that releases work reads (api, mcp, a2a).
Default off keeps release byte-identical; the consumer group is api-only (see deployment.yaml).
*/}}
{{- define "wes-work-planning.automationEnv" -}}
- name: AUTOMATION_CAPACITY_MODE
  value: {{ .Values.config.automationCapacityMode | quote }}
- name: AUTOMATION_OPEN_WORK_FACTOR
  value: {{ .Values.config.automationOpenWorkFactor | quote }}
{{- end }}

{{/* agents.colocate (warehouse-infra ADR 0012): "true" iff colocate, mcp and a2a are all on; else empty. */}}
{{- define "wes-work-planning.agentsColocated" -}}
{{- if and (.Values.agents | default dict).colocate .Values.mcp.enabled .Values.a2a.enabled }}true{{ end -}}
{{- end }}

{{- define "wes-work-planning.agentsFullname" -}}
{{- printf "%s-agents" (include "wes-work-planning.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
