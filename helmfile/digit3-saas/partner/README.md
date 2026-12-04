# Deploying DIGIT SaaS from a partner repo

A partner repo says **what** to deploy. **How** lives here, in egovernments/helm-charts: the
master helmfile (`../helmfile.yaml.gotmpl`), the product helmfiles and their releases
(`../../products`), the services helmfile (`../services.yaml.gotmpl`) and the Argo CD setup
(`../argocd`). The partner repo can override any of it.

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

## One deployment process, run by a person or by Argo CD

Both run the **same helmfile** (the entry `helmfile.yaml.gotmpl`), on the **same files**
(`environments/<env>.yaml` + secrets), with the **same helm-charts-ref**. The only difference is
who runs it:

| | Without Argo CD | With Argo CD (production) |
|---|---|---|
| a change | commit to the partner repo | commit to the partner repo |
| applied by | a person: `DIGIT_ENV=<env> helmfile apply` | Argo CD: `helmfile template -l name=<release>` for each release, then sync |
| order | helmfile: products in order, `needs` inside a product | the same order as sync waves (release label `wave`) |
| first time | `helmfile -l product=backbone apply`, then `-l product=core`, ... | `helmfile -l product=argocd apply` once; Argo CD does the rest |
| tools | helmfile 1.x (as the Argo CD sidecar: `ghcr.io/helmfile/helmfile:v1.8.4`), helm-diff, helm-secrets, sops | in the Argo CD repo-server sidecar (that image) |

Deployment logic belongs in charts and helmfile templates, not in helmfile hooks, so both paths
stay identical (Argo CD runs `helmfile template`, which skips hooks).

### Without Argo CD

```bash
cd deploy-as-code
export DIGIT_ENV=<env>                       # environments/<env>.yaml (+ -secrets.yaml if present)
helmfile list                                # every release, its product and chart version
helmfile -l product=backbone apply           # first time: backbone, then core, then the rest
helmfile -l product=core apply
helmfile apply                               # later: everything that changed
helmfile -l name=workflow diff               # one release
```

### With Argo CD

In the environment file:

```yaml
argocd:
  enabled: true
  repoURL: https://github.com/<partner>/<repo>.git    # this repo
  revision: main                                     # branch or tag Argo CD follows
  path: deploy-as-code                               # folder of helmfile.yaml.gotmpl
  sops:
    awsRoleArn: arn:aws:iam::<account>:role/<role>   # AWS: IRSA role, kms:Decrypt on the SOPS key
    # azureClientId: <client id>                     # Azure: workload identity, Key Vault decrypt
  values: {}                                         # any argo-cd chart values (SSO, RBAC, ...)
```

Then once: `DIGIT_ENV=<env> helmfile -l product=argocd apply`. It installs Argo CD (at
`https://<domain>/argocd`, password: `kubectl -n argocd get secret argocd-initial-admin-secret`)
and the root Application `digit`. The root app lists the environment's releases with the entry
helmfile and creates one Application per release. Argo CD manages itself too: a new Argo CD
version or setting is a commit like any other.

From then on nobody runs helmfile against the cluster: every change (environment file, version,
override, own chart or helmfile, `helm-charts-ref`) is a commit, and Argo CD applies it. A
release removed from the environment (or `enabled: false`) loses its Application and is pruned.

Private partner repo: add its credentials in the **secrets file**:

```yaml
argocd:
  values:
    configs:
      repositories:
        partner: {url: https://github.com/<partner>/<repo>.git, username: x, password: <token>}
```

## The environment file

```yaml
helm-charts-ref: 9f1c2e7d...                # helm-charts tag or full commit SHA
global:
  domain: dev.partner.org                   # to every product, service and helmfile
repositories:                               # extra chart repos, for charts overrides and services
  - {name: partner, url: https://charts.partner.org}

products:                                   # DIGIT products, from helm-charts
  backbone:
    version: 3.1.0                          # a release: chart version of every chart in it
    values:
      cluster-configs: {...}                # <chart>: Helm values
      kibana: {enabled: false}              # drop a service of the product
  core:
    version: 3.1.0
    charts:
      workflow: 3.1.7                       # another version of one chart
      notify: {chart: ./charts/notify}      # another chart: local chart in this repo
      filestore: {chart: partner/filestore, version: 2.0.0}   # or from another repository
    values:
      workflow:
        image: {tag: v3.0.4-abc1234}        # image override = ordinary Helm values
  studio:
    version: 3.0.0
    namespace: studio                       # backbone's cluster-configs prepares the namespace
    helmfile: ./helmfiles/studio.yaml.gotmpl   # replace the whole product helmfile
  health:
    version: 3.0.0
    enabled: false                          # uninstall the whole product

services:                                   # the partner's own charts, no helmfile needed
  releases:
    grievance:
      chart: partner/grievance              # packaged chart (+ version)
      version: 1.2.0
      values: {...}
    reports:
      chart: ./charts/reports               # local chart in this repo
      namespace: reports
      needs: [egov/grievance]               # only other services
      values: {...}

helmfiles:                                  # the partner's own helmfiles
  - path: helmfiles/payments.yaml.gotmpl
    values: {...}

argocd: {enabled: false}                    # see above
```

Order: argocd, backbone, core, the other products by name, `services`, then `helmfiles` in list
order. With Argo CD: the release label `wave` (argocd -1, backbone 0-3, core 4-6, other products
10-12, services 20, releases without a `wave` label 30).

### Override anything

| To change | Where | Effect |
|---|---|---|
| a whole product's version | `products.<p>.version` | a release in `helmfile/products/<p>/v<major>/releases/` |
| drop one service of a product | `products.<p>.values.<chart>.enabled: false` | uninstalled (Argo CD: no Application) |
| a service's values / image | `products.<p>.values.<chart>` | merged over the chart defaults |
| one chart's version | `products.<p>.charts.<chart>: <version>` | |
| one chart itself | `products.<p>.charts.<chart>: {chart: ./charts/x}` or `{chart: <repo>/<c>, version}` | same release name, namespace and order, your chart |
| add a chart to a product | the same, with a new chart name | backbone: namespace backbone, after cluster-configs |
| a whole product | `products.<p>.helmfile: ./helmfiles/<x>.yaml.gotmpl` | your helmfile gets the same `.Values` (`product`, `global`, `<chart>` values, `partnerDir`); label its releases `product: <p>` and a `wave` |
| the deployment logic | `helm-charts-ref` | |

A replaced chart gets the values the original got (`global` + `namespace` for DIGIT common-based
charts, plus `products.<p>.values.<chart>`).

### Onboard a new service

| The service is | Do |
|---|---|
| a packaged chart (Helm repo or OCI) | add it to `services.releases` (`chart: <repo>/<chart>` or `oci://...`, `version`) and its repo to `repositories` |
| a chart in the partner repo | put it in `charts/<name>/`, add it to `services.releases` with `chart: ./charts/<name>` |
| several releases with their own order, other repos | write `helmfiles/<name>.yaml.gotmpl`, add it to `helmfiles` |
| a DIGIT product chart (in helm-charts) | nothing to add: list the product, or `products.<p>.charts` for a chart newer than the release |

Every service gets `{global, namespace}` (DIGIT common-chart values); set `common: false` for
a chart that rejects unknown values. Services are labelled `product: services`, so
`helmfile -l product=services apply` deploys only them, `-l service=<name>` one of them.

A partner helmfile gets `global`, `repositories` and `partnerDir` plus its `values`; chart paths
in it are relative to the helmfile itself. Give its releases a `wave` label for Argo CD order.
Release names must be unique in the environment (they name the Argo CD Applications).

### Secrets

`environments/<env>-secrets.yaml`, same layout as the environment file, encrypted with
`sops -e -i`. Shared Secrets: `products.backbone.values.cluster-configs.secrets.<name>`. A
service's own secret values: `services.releases.<name>.values...`. Argo CD decrypts it in its
sidecar with the cloud identity in `argocd.sops`.

### Testing a helm-charts change

`DIGIT_HELM_CHARTS_DIR=/path/to/helm-charts` (a checkout) takes the place of `helm-charts-ref`
(person only). Or set `helm-charts-ref` to the PR branch; pin a tag or full commit SHA for real
environments.
