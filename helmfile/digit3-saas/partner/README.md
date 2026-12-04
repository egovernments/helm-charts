# Deploying DIGIT SaaS from a partner repo

A partner repo says **what** to deploy. **How** lives here, in egovernments/helm-charts: the
master helmfile (`../helmfile.yaml.gotmpl`), the product helmfiles and their releases
(`../../products`), and the services helmfile (`../services.yaml.gotmpl`).

## Partner repo layout

```
<partner-repo>/
  infra-as-code/                    Terraform for the environment's cluster, database, buckets
  deploy-as-code/                   (any folder name)
    helmfile.yaml.gotmpl            copy of ./helmfile.yaml.gotmpl, unchanged
    .sops.yaml                      SOPS rule for the secrets files (cloud KMS key)
    environments/
      <env>.yaml                    what to deploy: products + versions, overrides, own services
      <env>-secrets.yaml            passwords and keys, same layout, SOPS-encrypted
    charts/<name>/                  optional: the partner's own local charts
    helmfiles/<name>.yaml.gotmpl    optional: the partner's own helmfiles
```

No DIGIT helmfile, chart or release list is copied: they come from helm-charts at the
environment's `helm-charts-ref`.

## Deploy

```bash
cd deploy-as-code
export DIGIT_ENV=<env>                       # environments/<env>.yaml (+ -secrets.yaml if present)
helmfile list                                # every release, its product and chart version
helmfile -l product=backbone apply           # first time: backbone, then core, then the rest
helmfile -l product=core apply
helmfile apply                               # everything, in order
helmfile -l name=workflow diff               # one release
```

Needs helmfile (0.171+ or 1.x), Helm, the helm-diff plugin, and for the secrets file the
helm-secrets plugin + sops with access to the KMS key.

Testing a helm-charts change before it is merged: `DIGIT_HELM_CHARTS_DIR=/path/to/helm-charts`
(a checkout) takes the place of `helm-charts-ref`. Or set `helm-charts-ref` to the PR branch;
pin a tag or full commit SHA for real environments.

## The environment file

```yaml
helm-charts-ref: 9f1c2e7d...                # helm-charts tag or full commit SHA
global:
  domain: dev.partner.org                   # to every product, service and helmfile

products:                                   # DIGIT products, from helm-charts
  backbone:
    version: 3.1.0                          # a release: chart version of every chart in it
    values:
      cluster-configs: {...}                # <chart>: Helm values
      seaweedfs: {enabled: false}           # leave one chart of the release out
  core:
    version: 3.1.0
    charts:                                 # per-chart version overrides on top of the release
      workflow: 3.1.7
    values:
      workflow:
        image: {tag: v3.0.4-abc1234}        # image override = ordinary Helm values
  studio:
    version: 3.0.0
    namespace: studio                       # backbone's cluster-configs prepares the namespace
  health:
    version: 3.0.0
    enabled: false                          # uninstall the whole product

services:                                   # the partner's own charts, no helmfile needed
  repositories:
    - {name: partner, url: https://charts.partner.org}
  releases:
    grievance:
      chart: partner/grievance              # packaged chart (+ version)
      version: 1.2.0
      values: {...}
    reports:
      chart: ./charts/reports               # local chart in the partner repo
      namespace: reports
      needs: [egov/grievance]               # only other services
      values: {...}

helmfiles:                                  # the partner's own helmfiles
  - path: helmfiles/payments.yaml.gotmpl
    values: {...}
```

Order: backbone, core, the other products by name, `services`, then `helmfiles` in list order.

### Override versions

| To change | Where |
|---|---|
| a whole product | `products.<p>.version` (a release in `helmfile/products/<p>/v<major>/releases/`) |
| one chart of a product | `products.<p>.charts.<chart>: <version>` |
| an image | `products.<p>.values.<chart>.image.tag` (and `global.mode: dev`) |
| the deployment logic itself | `helm-charts-ref` |

### Onboard a new service

| The service is | Do |
|---|---|
| a packaged chart (Helm repo or OCI) | add it to `services.releases` (`chart: <repo>/<chart>` or `oci://...`, `version`) and its repo to `services.repositories` |
| a chart in the partner repo | put it in `charts/<name>/`, add it to `services.releases` with `chart: ./charts/<name>` |
| several releases with their own order, hooks, other repos | write `helmfiles/<name>.yaml.gotmpl`, add it to `helmfiles` |
| a DIGIT product chart (in helm-charts) | nothing to add: list the product, or `products.<p>.charts` for a chart newer than the release |

Every service gets `{global, namespace}` (DIGIT common-chart values); set `common: false` for
a chart that rejects unknown values. Services are labelled `product: services`, so
`helmfile -l product=services apply` deploys only them, `-l service=<name>` one of them.

A partner helmfile gets `global` and `partnerDir` plus its `values`; chart paths in it are
relative to the helmfile itself.

### Secrets

`environments/<env>-secrets.yaml`, same layout as the environment file, encrypted with
`sops -e -i`. Shared Secrets: `products.backbone.values.cluster-configs.secrets.<name>`. A
service's own secret values: `services.releases.<name>.values...`.
