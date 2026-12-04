#!/usr/bin/env bash
# Argo CD config-management plugin "digit-saas-helmfile": Argo CD runs the same helmfile a person
# runs, on the same files, instead of that person.
#
#   person:    DIGIT_ENV=<env> helmfile apply           (or -l product=core, -l name=workflow)
#   Argo CD:   DIGIT_ENV=<env> helmfile template -l name=<release>,namespace=<ns>   per Application
#
# The current directory is the Application's path in the partner repo: the folder with the partner
# entry helmfile (helmfile.yaml.gotmpl) and environments/. The plugin command (argocd/helmfile)
# fetched this script from helm-charts at the environment's helm-charts-ref, so a new
# helm-charts-ref moves the deployment logic and this script together. Manifests on stdout only.
#
#   MODE=apps     root Application: one Application per installed release of the environment,
#                 ordered by the release label "wave" (sync-wave; releases without one: 30).
#                 Label createonly=<Secret>[+<Secret>]: Secrets a chart generates once with lookup,
#                 which helm template can't: Argo CD creates them, then leaves their data alone.
#                 Label argocd=skip: not deployed by Argo CD (the root app itself).
#   MODE=release  one release (RELEASE, NAMESPACE): helmfile template of just that release.
#
# Inputs (Application spec.source.plugin.env -> ARGOCD_ENV_*): MODE, DIGIT_ENV, RELEASE,
# NAMESPACE, PROJECT. Secrets file: helm-secrets + sops in the sidecar (cloud KMS identity).
set -euo pipefail
export HOME=/tmp HELM_CACHE_HOME=/tmp/helm/cache
# parallel renders: own Helm config (repositories.yaml lock), shared chart cache
HELM_CONFIG_HOME=$(mktemp -d /tmp/helm-config.XXXXXX); export HELM_CONFIG_HOME
work=$(mktemp -d /tmp/plugin.XXXXXX)
trap 'rm -rf "$HELM_CONFIG_HOME" "$work"' EXIT
export DIGIT_ENV=${ARGOCD_ENV_DIGIT_ENV:?DIGIT_ENV missing}
[[ $DIGIT_ENV =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "bad DIGIT_ENV '$DIGIT_ENV'" >&2; exit 1; }
unset DIGIT_HELM_CHARTS_DIR
log="$work/log"
run() { "$@" 2>"$log" || { cat "$log" >&2; exit 1; }; }

case "${ARGOCD_ENV_MODE:?MODE missing}" in
  apps)
    run helmfile list --output json > "$work/releases.json"
    dups=$(jq -r '[.[] | select(.installed) | .name] | group_by(.) | map(select(length > 1) | .[0]) | join(" ")' "$work/releases.json")
    [ -z "$dups" ] || { echo "release names used twice ($dups): Argo CD Applications are named after releases" >&2; exit 1; }
    jq -r --arg repo "$ARGOCD_APP_SOURCE_REPO_URL" --arg rev "$ARGOCD_APP_SOURCE_TARGET_REVISION" \
          --arg path "$ARGOCD_APP_SOURCE_PATH" --arg argons "${ARGOCD_APP_NAMESPACE:-argocd}" \
          --arg env "$DIGIT_ENV" --arg project "${ARGOCD_ENV_PROJECT:-default}" '
      .[] | select(.installed)
      | (.labels | split(",") | map(select(. != "") | split(":") | {(.[0]): (.[1:] | join(":"))}) | add // {}) as $l
      | select(($l.argocd // "") != "skip")
      | (($l.createonly // "") | split("+") | map(select(. != ""))) as $createonly
      | {
          apiVersion: "argoproj.io/v1alpha1", kind: "Application",
          metadata: {
            name: .name, namespace: $argons,
            labels: ({"digit.org/environment": $env}
              + (if $l.product then {"digit.org/product": $l.product} else {} end)),
            annotations: {"argocd.argoproj.io/sync-wave": ($l.wave // "30")},
            finalizers: ["resources-finalizer.argocd.argoproj.io"]
          },
          spec: ({
            project: $project,
            source: {repoURL: $repo, targetRevision: $rev, path: $path,
              plugin: {name: "digit-saas-helmfile", env: [
                {name: "MODE", value: "release"},
                {name: "DIGIT_ENV", value: $env},
                {name: "RELEASE", value: .name},
                {name: "NAMESPACE", value: .namespace}]}},
            destination: {server: "https://kubernetes.default.svc", namespace: .namespace},
            syncPolicy: {
              automated: {prune: true, selfHeal: true},
              syncOptions: (["CreateNamespace=true", "ServerSideApply=true", "SkipDryRunOnMissingResource=true"]
                + (if ($createonly | length) > 0 then ["RespectIgnoreDifferences=true"] else [] end)),
              retry: {limit: 20, backoff: {duration: "30s", factor: 2, maxDuration: "10m"}}
            }
          } + (if ($createonly | length) > 0 then
              {ignoreDifferences: [$createonly[] | {group: "", kind: "Secret", name: ., jsonPointers: ["/data"]}]}
            else {} end))
        }
      | "---", (. | tojson)' "$work/releases.json"
    ;;
  release)
    : "${ARGOCD_ENV_RELEASE:?RELEASE missing}" "${ARGOCD_ENV_NAMESPACE:?NAMESPACE missing}"
    # --api-versions: CRD groups the platform provides, so charts render the same objects as
    # helmfile apply does against the live cluster.
    run helmfile template --include-crds --skip-tests \
      --args "--api-versions=monitoring.coreos.com/v1 --api-versions=cert-manager.io/v1" \
      -l "name=${ARGOCD_ENV_RELEASE},namespace=${ARGOCD_ENV_NAMESPACE}" > "$work/out.yaml"
    cat "$work/out.yaml"
    ;;
  *) echo "unknown MODE '$ARGOCD_ENV_MODE'" >&2; exit 1 ;;
esac
