# kargo-pipelines

Kargo promotion pipelines for DIGIT products, configured from the **environment file**. A single
release renders every Kargo project listed in the file: Project, ProjectConfig, Warehouses,
Stages, access (RBAC), verification and credentials.

It does **not** install Kargo itself. The cluster needs the Kargo control plane (upstream chart
`oci://ghcr.io/akuity/kargo-charts/kargo`, 1.11.x), and Argo Rollouts if `verify.enabled`.

## What a Freight carries

Each service gets one Warehouse. `freight` decides what goes into its Freight. Set it for a
project, and override it per service:

| Product | `freight` | Promotion writes into the env file |
|---|---|---|
| backbone (packaged chart only) | `{image: false, chart: true}` | `<svc>.chart-version` |
| core, lpms (chart + build) | `{image: true, chart: true}` (default) | `<svc>.chart-version`, `<svc>.image.tag` (+ `initContainers.dbMigration.image.tag` with `dbMigration: true`) |
| own chart in Git (build only) | `{image: true, chart: false}` | `<svc>.image.tag` |

**Anything else:**
- `configPath`: promote a Git path along with the build.
- `extraSubscriptions`: any other Warehouse subscription, for example a second image.
- `extraUpdates`: write more keys.
- `extraSteps`: add promotion steps.

## Environment file

Put a `kargo-pipelines:` block in the env file:

```yaml
kargo-pipelines:
  defaults:                                   # every project
    git:
      repoURL: https://github.com/egovernments/DIGIT-DevOps.git
    stages:
      - name: sandbox
        branch: unified-sandbox
        envFile: environments/unified-sandbox.yaml
        argocdUpdate: true                    # sync the Argo CD app after the push (same cluster)
    serviceDefaults:
      freightCreationPolicy: Manual           # assemble Freight in the UI
    teams:
      - name: devops
        role: admin
        groups: ["egovernments:devops"]

  projects:
    backbone:
      chartRepo: https://helm.digit.org/digit3/backbone
      freight: {image: false, chart: true}
      services: [kafka-kraft, valkey, openbao, {name: postgresql, valuesKey: postgres}]
    core:
      chartRepo: https://helm.digit.org/digit3/core
      allowTags: '^(v?[0-9]+\.[0-9]+\.[0-9]+|master-[0-9a-f]{7,})$'
      services:
        - {name: workflow, dbMigration: true}
        - {name: boundary, dbMigration: true}
    lpms:
      chartRepo: https://helm.digit.org/digit3/lpms
      services:
        - {name: vc, dbMigration: true}
        - {name: license-admin, freight: {chart: false}}   # this one: build only
```

Put the credentials in the secrets file. Kargo needs write access to `git.repoURL`:

```yaml
kargo-pipelines:
  defaults:
    credentials:
      github: {type: git, repoURL: "https://github.com/egovernments/DIGIT-DevOps.git", username: <user>, password: <token>}
```

**How the values combine:**
- **Project and service values:** effective project = `defaults` merged with `projects.<name>`. Effective service = `serviceDefaults` merged with the service entry.
- **Merge rules:** maps merge key by key. Lists (`services`, `stages`, `teams`) are replaced. `false`, `0` and `""` do override.
- **Wrapper is optional:** the same keys also work without the `kargo-pipelines:` wrapper (for example, a helmfile release's own values).
- **Several values files:** Helm merges them in order, so the secrets file can add `credentials` and `teams`.

## Deploy with Argo CD

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: kargo-pipelines
  namespace: argocd
spec:
  project: kargo
  sources:
    - repoURL: https://helm.digit.org/digit3/backbone
      chart: kargo-pipelines
      targetRevision: 1.0.0
      helm:
        valueFiles:
          - $values/environments/unified-sandbox.yaml
          - secrets://$values/environments/unified-sandbox-secrets.yaml   # helm-secrets
    - repoURL: https://github.com/egovernments/DIGIT-DevOps.git
      targetRevision: unified-sandbox
      ref: values
  destination:
    server: https://kubernetes.default.svc
    namespace: kargo
  ignoreDifferences:                        # CRD default, avoids a permanent OutOfSync
    - group: kargo.akuity.io
      kind: Warehouse
      jqPathExpressions: ['.spec.subscriptions[]?.image.strictSemvers']
  syncPolicy:
    automated: {selfHeal: true, prune: true}
    syncOptions: [CreateNamespace=false, RespectIgnoreDifferences=true]
```

- **AppProject permissions:** it must allow `kargo.akuity.io/Project`, `ClusterRoleBinding` (only when `teams` is set) and every project namespace.
- **Project namespaces:** Kargo creates them. The Project has sync wave `-1`, so it is created before the rest.
- **One Application per project:** an ApplicationSet works too. Use the same values and set `projects.<other>.enabled: false`.

## Service keys

| Key | Default | Meaning |
|---|---|---|
| `name` | required | Warehouse name; Stages are `<name>-<stage>` |
| `enabled` | `true` | `false` = no pipeline for this service |
| `freight.image` / `freight.chart` | project's `freight` | what the Freight carries (see above) |
| `repo` | `name` | image is `<registry>/<repo>` |
| `chart` | `name` | chart name in `chartRepo` |
| `chartRepo`, `chartSemver` | project's | per-service chart repository / version constraint |
| `valuesKey` | `name` | env-file block the keys are written under |
| `dbMigration` | `false` | also write `dbMigrationTagKey` |
| `allowTags`, `extraAllowTags` | project's `allowTags` | image tag regex (extra = OR-ed onto the project's) |
| `imageSelectionStrategy`, `discoveryLimit`, `cacheByTag`, `interval`, `freightCreationPolicy` | `serviceDefaults` | Warehouse settings |
| `configPath` | none | Git path promoted with the build (copied from the Freight's commit) |
| `envFile`, `envFiles.<stage>` | stage's `envFile` | write to another file, e.g. a split env folder |
| `autoPromotion.<stage>` | stage's `autoPromotion` | per-service auto-promotion |
| `argocdApp` | `<argocdAppPrefix><name>` | Application synced by `argocdUpdate` |
| `namespace`, `deploymentName` | `verify.namespace`, `name` | where verification looks |
| `functionalCheck` | none | `{script, env, timeoutSeconds, settleSeconds}`; script from `checks` values or the chart's `checks/` |
| `extraSubscriptions` | `[]` | more Warehouse subscriptions, verbatim |
| `extraUpdates` | `[]` | `{key, value}` (under `valuesKey`) or `{rootKey, value}`; `value` may use Kargo expressions |
| `extraSteps` | `[]` | promotion steps added after the env-file write, before the commit |

**Project keys:**
- **All `defaults` keys:** see `values.yaml`.
- **`project`:** the Kargo project or namespace name, if it differs from the key.
- **`enabled`:** set to `false` to skip the project.
- **`stages`:**
  - required: `name`, `branch`, `envFile`;
  - optional: `from`, `direct`, `autoPromotion`, `argocdUpdate`, `argocdNamespace`, `verifyKubeconfigSecret`, `color`.

**Stages that only accept mainline builds:** list them in `masterOnlyStages`. On those stages, an image whose tag doesn't match `masterTagRegex` (`^master-`) fails the Promotion before anything is written.

**Write mode:** `envFileWrite`:
- `merge` (default) creates missing keys.
- `update` (yaml-update) only replaces keys that already exist.

## Access

`teams` gives GitHub teams or individual people access to one project. The groups claim is
`<org>:<team-slug>`, from Dex's GitHub connector with `teamNameField: slug`. Each entry has:

- `role`: `admin`, `promoter` or `viewer`.
- `groups` and/or `emails`.
- `promoteStages` (promoter only): the stages this team may promote to.
- `manageFreight`: create, edit and delete Freight.

Login and the project list need a ServiceAccount in `globalNamespace` (default `kargo`). That
namespace must be in the API server's `GLOBAL_SERVICE_ACCOUNT_NAMESPACES`.

## Verification

With `verify.enabled: true` and a stage's `verifyKubeconfigSecret`, each promotion is checked:

- **Built-in check:** confirms the Deployment runs the promoted tag on all replicas and stays healthy for `stableSeconds`.
- **Functional check:** a service's `functionalCheck` script also runs.
- **Where scripts come from:** the chart ships `superset.sh`, `clickhouse.sh` and `clickhouse-operator.sh`. You can add your own inline under `checks:`.

## Coming from the DIGIT-DevOps kargo chart

An existing `config/projects/<p>.yaml` (top-level `kargo:` block) renders unchanged with this chart.
That covers all digit-lts and unified-dev projects as of this version. The only exception is the
unified-dev default dockerhub `webhookReceivers`; set it in the project.
