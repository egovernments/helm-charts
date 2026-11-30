{{- define "seaweedfs.fullname" -}}
{{- default "seaweedfs" .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "seaweedfs.namespace" -}}
{{- default .Release.Namespace .Values.namespace -}}
{{- end -}}

{{- define "seaweedfs.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "seaweedfs.secretName" -}}
{{- if .Values.auth.existingSecret -}}
{{- .Values.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-auth" (include "seaweedfs.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "seaweedfs.accessKeyKey" -}}
{{- ((.Values.auth.existingSecretKeys | default dict).accessKey) | default "accesskey" -}}
{{- end -}}
{{- define "seaweedfs.secretKeyKey" -}}
{{- ((.Values.auth.existingSecretKeys | default dict).secretKey) | default "secretkey" -}}
{{- end -}}

{{/* S3 actions of the identity, as a JSON list (written into s3.json at pod start). */}}
{{- define "seaweedfs.actions" -}}
{{- $actions := list -}}
{{- if eq .Values.auth.scope "admin" -}}
{{- $actions = list "Admin" "Read" "Write" "List" "Tagging" -}}
{{- else if eq .Values.auth.scope "buckets" -}}
{{- range .Values.provisioning.buckets -}}
{{- $b := required "provisioning.buckets[].name is required" .name -}}
{{- $actions = concat $actions (list (printf "Read:%s" $b) (printf "Write:%s" $b) (printf "List:%s" $b) (printf "Tagging:%s" $b)) -}}
{{- end -}}
{{- if not $actions -}}
{{- fail "auth.scope: buckets needs at least one provisioning.buckets entry (or set auth.scope: admin)" -}}
{{- end -}}
{{- else -}}
{{- fail "auth.scope must be buckets or admin" -}}
{{- end -}}
{{- toJson $actions -}}
{{- end -}}

{{- define "seaweedfs.labels" -}}
app: {{ include "seaweedfs.fullname" . }}
release: {{ .Release.Name }}
{{- end -}}

{{/* Selector labels exclude the release name, so Services keep their endpoints whatever
     release name the chart is installed under. */}}
{{- define "seaweedfs.selectorLabels" -}}
app: {{ include "seaweedfs.fullname" . }}
{{- end -}}
