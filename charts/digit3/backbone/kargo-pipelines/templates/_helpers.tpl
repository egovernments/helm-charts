{{/*
kp.merge: deep merge of .over onto .base, returned as JSON.
Maps merge recursively; anything else (lists, scalars, false, 0, "") in .over replaces .base.
Sprig's merge/mergeOverwrite skip zero values, so `enabled: false` could not override a
default `true` with them -- hence this helper.
*/}}
{{- define "kp.merge" -}}
{{- $out := deepCopy (.base | default dict) -}}
{{- range $key, $val := (.over | default dict) -}}
{{- $cur := get $out $key -}}
{{- if and (kindIs "map" $val) (kindIs "map" $cur) -}}
{{- $_ := set $out $key (include "kp.merge" (dict "base" $cur "over" $val) | fromJson) -}}
{{- else -}}
{{- $_ := set $out $key $val -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
kp.values: the chart values with the environment file's `kargo-pipelines:` block merged on top.
*/}}
{{- define "kp.values" -}}
{{- $v := omit .Values "kargo-pipelines" -}}
{{- with (index .Values "kargo-pipelines") -}}
{{- $v = include "kp.merge" (dict "base" $v "over" .) | fromJson -}}
{{- end -}}
{{- toJson $v -}}
{{- end -}}

{{/*
kp.flag: first of .keys found (hasKey) in the dicts .in, in order; else .default.
*/}}
{{- define "kp.flag" -}}
{{- $found := false -}}
{{- $res := .default -}}
{{- range $d := .in -}}
{{- if and (not $found) (kindIs "map" $d) (hasKey $d $.key) -}}
{{- $res = get $d $.key -}}
{{- $found = true -}}
{{- end -}}
{{- end -}}
{{- if eq (toString $res) "false" }}false{{ else }}true{{ end -}}
{{- end -}}

{{/*
kp.projects: JSON list of effective, validated projects. Each project has its services
normalized: string entries become {name}, serviceDefaults are applied, disabled services are
dropped, and these computed keys are added:
  _image      bool    Freight carries the image tag
  _repo       string  <registry>/<repo>
  _chart      string  chart name ("" = no chart in Freight)
  _chartRepo  string
  _valuesKey  string  env-file block the promoted keys are written under
A legacy single-project `kargo:` block (the DIGIT-DevOps kargo chart's layout) is accepted too.
*/}}
{{- define "kp.projects" -}}
{{- $v := include "kp.values" . | fromJson -}}
{{- $defaults := $v.defaults | default dict -}}
{{- $raw := dict -}}
{{- range $name, $p := ($v.projects | default dict) -}}
{{- $_ := set $raw $name ($p | default dict) -}}
{{- end -}}
{{- with $v.kargo -}}
{{- if .project -}}
{{- /* the old chart's defaults, so an existing config file renders as before */ -}}
{{- $legacy := dict "envFileWrite" "update" "masterOnlyStages" (list "uat") "argocdAppPrefix" "egov-" "freight" (dict "chart" false) -}}
{{- $_ := set $raw .project (include "kp.merge" (dict "base" $legacy "over" .) | fromJson) -}}
{{- end -}}
{{- end -}}
{{- $out := list -}}
{{- range $name, $p := $raw -}}
{{- $k := include "kp.merge" (dict "base" $defaults "over" $p) | fromJson -}}
{{- if ne (toString (get $k "enabled")) "false" -}}
{{- $_ := set $k "project" ($k.project | default $name) -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $k.project) -}}
{{- fail (printf "kargo-pipelines: project name %q must be a valid namespace name (lowercase letters, digits, '-')" $k.project) -}}
{{- end -}}

{{- /* stages */ -}}
{{- $stageNames := list -}}
{{- range $i, $s := ($k.stages | default list) -}}
{{- range $req := list "name" "branch" "envFile" -}}
{{- if not (get $s $req) -}}
{{- fail (printf "kargo-pipelines: project %q, stages[%d]: %q is required" $k.project $i $req) -}}
{{- end -}}
{{- end -}}
{{- if has $s.name $stageNames -}}
{{- fail (printf "kargo-pipelines: project %q has two stages named %q" $k.project $s.name) -}}
{{- end -}}
{{- if and $s.from (not (has $s.from $stageNames)) -}}
{{- fail (printf "kargo-pipelines: project %q, stage %q: from %q must name an EARLIER stage (have: %s)" $k.project $s.name $s.from (join ", " $stageNames)) -}}
{{- end -}}
{{- $stageNames = append $stageNames $s.name -}}
{{- end -}}
{{- range $ms := ($k.masterOnlyStages | default list) -}}
{{- if not (has $ms $stageNames) -}}
{{- fail (printf "kargo-pipelines: project %q: masterOnlyStages entry %q is not a stage (have: %s)" $k.project $ms (join ", " $stageNames)) -}}
{{- end -}}
{{- end -}}

{{- /* services */ -}}
{{- $svcs := list -}}
{{- $names := list -}}
{{- $pf := $k.freight | default dict -}}
{{- range $i, $s := ($k.services | default list) -}}
{{- if kindIs "string" $s -}}{{- $s = dict "name" $s -}}{{- end -}}
{{- $s = include "kp.merge" (dict "base" ($k.serviceDefaults | default dict) "over" $s) | fromJson -}}
{{- if not $s.name -}}
{{- fail (printf "kargo-pipelines: project %q, services[%d]: name is required" $k.project $i) -}}
{{- end -}}
{{- if ne (toString (get $s "enabled")) "false" -}}
{{- if has $s.name $names -}}
{{- fail (printf "kargo-pipelines: project %q lists service %q twice" $k.project $s.name) -}}
{{- end -}}
{{- $names = append $names $s.name -}}
{{- $sf := $s.freight | default dict -}}
{{- /* image: service freight.image > legacy service `image: false` > project freight.image > true */ -}}
{{- $legacy := dict -}}
{{- if hasKey $s "image" -}}{{- $_ := set $legacy "image" (ne (toString $s.image) "false") -}}{{- end -}}
{{- $hasImage := eq (include "kp.flag" (dict "in" (list $sf $legacy $pf) "key" "image" "default" true)) "true" -}}
{{- /* chart: service freight.chart > a `chart: <name>` on the service > project freight.chart > false */ -}}
{{- $named := dict -}}
{{- if and $s.chart (kindIs "string" $s.chart) -}}{{- $_ := set $named "chart" true -}}{{- end -}}
{{- $hasChart := eq (include "kp.flag" (dict "in" (list $sf $named $pf) "key" "chart" "default" false)) "true" -}}
{{- $chartName := "" -}}
{{- if $hasChart -}}
{{- $chartName = (kindIs "string" $s.chart) | ternary $s.chart "" | default $s.name -}}
{{- end -}}
{{- $chartRepo := $s.chartRepo | default $k.chartRepo -}}
{{- if and $hasChart (not $chartRepo) -}}
{{- fail (printf "kargo-pipelines: project %q, service %q: its Freight carries the chart version, so set chartRepo (project or service)" $k.project $s.name) -}}
{{- end -}}
{{- if not (or $hasImage $hasChart $s.configPath $s.extraSubscriptions) -}}
{{- fail (printf "kargo-pipelines: project %q, service %q: its Freight would carry nothing; enable freight.image or freight.chart, or set configPath / extraSubscriptions" $k.project $s.name) -}}
{{- end -}}
{{- range $st := keys ($s.envFiles | default dict) -}}
{{- if not (has $st $stageNames) -}}
{{- fail (printf "kargo-pipelines: project %q, service %q: envFiles.%s is not a stage" $k.project $s.name $st) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $s "_image" $hasImage -}}
{{- $_ := set $s "_repo" (printf "%s/%s" $k.registry ($s.repo | default $s.name)) -}}
{{- $_ := set $s "_chart" $chartName -}}
{{- $_ := set $s "_chartRepo" $chartRepo -}}
{{- $_ := set $s "_valuesKey" ($s.valuesKey | default $s.name) -}}
{{- $svcs = append $svcs $s -}}
{{- end -}}
{{- end -}}
{{- $_ := set $k "services" $svcs -}}
{{- $_ := set $k "_stageNames" $stageNames -}}
{{- if and $svcs (not ($k.git | default dict).repoURL) -}}
{{- fail (printf "kargo-pipelines: project %q: git.repoURL (the repository with the env files) is required" $k.project) -}}
{{- end -}}
{{- if and $svcs (not $stageNames) -}}
{{- fail (printf "kargo-pipelines: project %q has services but no stages" $k.project) -}}
{{- end -}}
{{- $out = append $out $k -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
kp.tree: renders a nested map as YAML, every leaf a single-quoted string (so a tag such as
1.10 or a version such as 3.0 stays a string after the merge).
*/}}
{{- define "kp.tree" -}}
{{- range $key, $val := . }}
{{ $key }}:{{ if kindIs "map" $val }}{{ include "kp.tree" $val | trim | nindent 2 }}{{ else }} '{{ replace "'" "''" (toString $val) }}'{{ end }}
{{- end }}
{{- end -}}

{{/* Common labels */}}
{{- define "kp.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: kargo-pipelines
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
{{- end -}}
