{{- define "taskhive.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 50 | trimSuffix "-" }}
{{- end }}

{{- define "taskhive.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 50 | trimSuffix "-" }}
{{- else if contains (include "taskhive.name" .) .Release.Name }}
{{- .Release.Name | trunc 50 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "taskhive.name" .) | trunc 50 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "taskhive.nodes" -}}
{{ include "taskhive.fullname" . }}-nodes
{{- end }}

{{- define "taskhive.selector" -}}
app.kubernetes.io/name: {{ include "taskhive.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: node
{{- end }}

{{- define "taskhive.commonLabels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "taskhive.labels" -}}
{{ include "taskhive.commonLabels" . }}
{{ include "taskhive.selector" . }}
{{- end }}

{{- define "taskhive.image" -}}
{{- $repository := required "image.repository is required: where the TaskHive image was pushed to" .Values.image.repository -}}
{{- if .Values.image.digest -}}
{{ $repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ $repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}
{{- end }}

{{- define "taskhive.serviceAccount" -}}
{{- if .Values.serviceAccount.create -}}
{{ .Values.serviceAccount.name | default (include "taskhive.fullname" .) }}
{{- else -}}
{{ .Values.serviceAccount.name | default "default" }}
{{- end }}
{{- end }}

{{- define "taskhive.aclSecret" -}}
{{- if .Values.acl.existingSecret -}}
{{ .Values.acl.existingSecret }}
{{- else if .Values.acl.tokens -}}
{{ include "taskhive.fullname" . }}-acl
{{- else if not .Values.acl.allowUnauthenticated -}}
{{- fail "Nobody could connect: set acl.existingSecret or acl.tokens, or acl.allowUnauthenticated if everybody may read and write everything" -}}
{{- end }}
{{- end }}

{{/* The bytes of a quantity such as 2Gi. */}}
{{- define "taskhive.bytes" -}}
{{- $text := toString . -}}
{{- $units := dict "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "k" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000 "" 1 -}}
{{- $unit := regexFind "[A-Za-z]*$" $text -}}
{{- if not (hasKey $units $unit) }}{{ fail (printf "Can't read the memory limit %s" $text) }}{{ end -}}
{{- mulf (float64 (trimSuffix $unit $text)) (get $units $unit) | int64 -}}
{{- end }}

{{/* The configuration file. */}}
{{- define "taskhive.config" -}}
{{- $config := deepCopy .Values.config -}}
{{- range $key := list "store" "host" "port" "admin_host" "admin_port" "acl_file" "acls" "allow_unauthenticated" "tls_cert" "tls_key" "peer_tls" "peer_tls_ca" "peer_secret_file" "journal" "journal_enabled" "node_name" "advertise_host" "advertise_port" "advertise_tls_name" "replication_factor" }}
{{- if hasKey $config $key }}{{ fail (printf "config.%s can't be set, because the chart does. Use the other values" $key) }}{{ end }}
{{- end -}}
{{/* Helm would write large numbers like 1e+06. */}}
{{- range $key, $value := $config -}}
{{- if and (kindIs "float64" $value) (eq $value (floor $value)) }}{{ $_ := set $config $key (int64 $value) }}{{ end -}}
{{- end -}}
{{- $limit := dig "limits" "memory" "" .Values.resources -}}
{{- if and (not (hasKey $config "max_memory")) $limit -}}
{{- $_ := set $config "max_memory" (div (mul (include "taskhive.bytes" $limit | int64) (int64 .Values.memoryPercent)) 100) -}}
{{- end -}}
{{- $_ := set $config "store" (required "store.uri is required, such as s3://bucket/prefix" .Values.store.uri) -}}
{{- $_ := set $config "host" "0.0.0.0" -}}
{{- $_ := set $config "port" 7420 -}}
{{- $_ := set $config "admin_host" "0.0.0.0" -}}
{{- $_ := set $config "admin_port" 7421 -}}
{{- $_ := set $config "replication_factor" (int .Values.replicationFactor) -}}
{{- $_ := set $config "drain_on_shutdown" (dig "drain_on_shutdown" true $config) -}}
{{- if .Values.persistence.enabled -}}
{{- $_ := set $config "journal" "/var/lib/taskhive/journal" -}}
{{- else -}}
{{- $_ := set $config "journal_enabled" false -}}
{{- end -}}
{{- if include "taskhive.aclSecret" . -}}
{{- $_ := set $config "acl_file" "/etc/taskhive/acl/tokens" -}}
{{- else -}}
{{- $_ := set $config "allow_unauthenticated" true -}}
{{- end -}}
{{- if .Values.peerSecret.existingSecret -}}
{{- $_ := set $config "peer_secret_file" "/etc/taskhive/peer/secret" -}}
{{- end -}}
{{- if .Values.tls.enabled -}}
{{- $_ := set $config "tls_cert" "/etc/taskhive/tls/tls.crt" -}}
{{- $_ := set $config "tls_key" "/etc/taskhive/tls/tls.key" -}}
{{- $_ := set $config "peer_tls" true -}}
{{- $_ := set $config "peer_tls_ca" "/etc/taskhive/tls/ca.crt" -}}
{{- end -}}
{{ toYaml $config }}
{{- end }}

{{- define "taskhive.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end }}

{{- define "taskhive.podSecurity" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
fsGroup: 10001
fsGroupChangePolicy: OnRootMismatch
seccompProfile:
  type: RuntimeDefault
{{- end }}
