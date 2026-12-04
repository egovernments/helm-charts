{{- define "openbao.fullname" -}}
{{- default "openbao" .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "openbao.headless" -}}
{{- printf "%s-internal" (include "openbao.fullname" .) -}}
{{- end -}}

{{- define "openbao.namespace" -}}
{{- default .Release.Namespace .Values.namespace -}}
{{- end -}}

{{- define "openbao.serviceAccountName" -}}
{{- default (include "openbao.fullname" .) .Values.serviceAccount.name -}}
{{- end -}}

{{- define "openbao.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "openbao.labels" -}}
app: {{ include "openbao.fullname" . }}
release: {{ .Release.Name }}
{{- end -}}

{{/* Selector labels exclude the release name, so Services keep their endpoints whatever
     release name the chart is installed under. */}}
{{- define "openbao.selectorLabels" -}}
app: {{ include "openbao.fullname" . }}
{{- end -}}

{{/* "true" when the server uses the Shamir seal (no `seal` stanza, no static key). */}}
{{- define "openbao.shamir" -}}
{{- if and (not .Values.seal) (not .Values.staticSeal.secretName) }}true{{ end -}}
{{- end -}}

{{/* Secret the postStart hook unseals from (Shamir): autoUnseal.secretName, else the bootstrap
     Job's init Secret. Empty = no automatic unseal. */}}
{{- define "openbao.unsealSecret" -}}
{{- if .Values.autoUnseal.secretName -}}
{{- .Values.autoUnseal.secretName -}}
{{- else if and .Values.bootstrap.enabled (eq (include "openbao.shamir" .) "true") -}}
{{- .Values.bootstrap.initSecret -}}
{{- end -}}
{{- end -}}
