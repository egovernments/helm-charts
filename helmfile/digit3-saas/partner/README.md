# Deploying DIGIT SaaS from a partner repo

A partner repo says **what** to deploy. **How** lives here, in egovernments/helm-charts: the
master helmfile (`../helmfile.yaml.gotmpl`), the product helmfiles and their releases
(`../../products`), the services helmfile (`../services.yaml.gotmpl`) and the Argo CD setup
(`../argocd`). The partner repo can override any of it.

## Partner repo layout

```
<partner-repo>/
  helmfile.yaml.gotmpl            copy of ./helmfile.yaml.gotmpl, unchanged (or in a sub-folder, see below)
  .sops.yaml                      SOPS rule for the secrets files (age, or a cloud KMS key)
  environments/
    <env>.yaml                    what to deploy: deployment: + global + service blocks
    <env>-secrets.yaml            passwords and keys, same layout (SOPS-encrypted, or plain in a private repo)
    <env>/                        optional: the same environment split into several files
      10-backbone.yaml
      20-core.yaml
      90-secrets.yaml
  charts/<name>/                  optional: the partner's own local charts
  helmfiles/<name>.yaml.gotmpl    optional: the partner's own helmfiles
  infra-as-code/                  optional: Terraform, not read by the deployment
```

No DIGIT helmfile, chart or release list is copied: they come from helm-charts at the
environment's `helm-charts-ref`.

### Files of one environment

`DIGIT_ENV=<env>` reads, **merged in this order (later wins)**:

1. `environments/<env>.yaml` (optional when the folder exists);
2. `environments/<env>/*.yaml` and `*.yml`, in name order (`10-...`, `20-...`): split one environment
   by product, team or concern; a later file overrides an earlier one (e.g. `99-overrides.yaml`);
3. the secrets, after all values: `environments/<env>-secrets.yaml` and every folder file whose name
   contains `secrets`. Each is SOPS-decrypted if encrypted, read as plain values if not.

Other files in the folder (`README.md`, ...) are ignored. Every file has the usual layout
(`deployment:`, `global:`, service blocks); blocks merge across files, so a service's values may be
spread over several files. YAML anchors (`&x` / `*x`) work only inside one file.
**Keep `deployment.helm-charts-ref` in `environments/<env>.yaml`** (or, without that file, in a folder
file): Argo CD's plugin reads it from the same files in the same order.

### Several environments, several folders

| Layout | How |
|---|---|
| several environments in one repo (`dev`, `qa`, `prod`) | one file (or folder) per environment; each cluster is bootstrapped with its own `DIGIT_ENV`, its Argo CD reads only that environment (a change to `dev` re-renders `prod` with no difference: nothing syncs). Each may follow its own branch (`deployment.argocd.revision`) |
| several deployments in one repo (`partner-a/`, `partner-b/`) | each folder has its own `helmfile.yaml.gotmpl` + `environments/`; `deployment.argocd.path: partner-a` |
| one environment split over files | `environments/<env>/` as above |

Argo CD re-renders on every commit to the branch it follows and syncs only Applications whose output
changed, whichever file the change is in. Moving an existing Argo CD environment to a folder-only layout
(no `environments/<env>.yaml`): first move `helm-charts-ref` to a version with this support and let the
`argo-cd` Application sync (it updates the plugin), then split.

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

#### One service at a time

Every release can be deployed, diffed or rendered on its own, by its release name (= its block
name in the env file) or by product:

```bash
helmfile -l name=workflow diff               # one service
helmfile -l name=workflow apply
helmfile -l name=workflow -l name=notify apply   # several (OR)
helmfile -l product=lpms apply               # one product
helmfile -l product=services apply           # the partner's own services
helmfile -l name=workflow template           # the manifests, no cluster needed
```

Only the selected releases are touched: their `needs` are not deployed along (helmfile's
`--skip-needs` default); add `--include-needs` to deploy those too. The values, versions and
secrets are exactly those of a full `helmfile apply`.

### With Argo CD

In the environment file:

```yaml
deployment:
  argocd:
    enabled: true
    repoURL: https://github.com/<partner>/<repo>.git    # this repo
    revision: main                                     # branch or tag Argo CD follows
    path: deploy-as-code                               # folder of helmfile.yaml.gotmpl
    sops:                                            # how the plugin decrypts the secrets file (table below)
      ageKeySecret: sops-age                         # age key, any cloud / SDC
      # awsRoleArn: arn:aws:iam::<account>:role/<role>   # AWS KMS: IRSA role with kms:Decrypt
      # azureClientId: <client id>                     # Azure Key Vault: workload identity
argo-cd: {}                                            # argo-cd chart values (SSO, RBAC, ...), a
                                                       # service block like any other
```

Then once: `DIGIT_ENV=<env> helmfile -l product=argocd apply`. It installs Argo CD (at
`https://<domain>/argocd`, password: `kubectl -n argocd get secret argocd-initial-admin-secret`)
and the root Application `digit`. The root app lists the environment's releases with the entry
helmfile and creates one Application per release. Argo CD manages itself too: a new Argo CD
version or setting is a commit like any other.

From then on nobody runs helmfile against the cluster: every change (a service block, a version,
an override, an own chart or helmfile, `helm-charts-ref`) is a commit, and Argo CD applies it. A
release removed from the environment (or `enabled: false`) loses its Application and is pruned.

#### How Argo CD reads the secrets file

Argo CD renders from Git, so the secrets file in the repo must be readable by its plugin sidecar:

| Repo | Secrets file | `deployment.argocd.sops` | One-time setup |
|---|---|---|---|
| any (public too) | SOPS + **age** (any cloud, SDC, no KMS) | `ageKeySecret: sops-age` | none extra: run the bootstrap with `SOPS_AGE_KEY_FILE` exported; it stores the key in Secret `argocd/sops-age` (never in Git or a Helm release) |
| any | SOPS + AWS KMS | `awsRoleArn: <IRSA role>` | KMS key + IAM role for `argocd/argocd-repo-server` with `kms:Decrypt` |
| any | SOPS + Azure Key Vault | `azureClientId: <client id>` | workload identity with Key Vault decrypt |
| **private only** | **plain** (not encrypted) | nothing | none. Only for a private repo: everyone with read access sees every password |

age: `age-keygen -o key.txt`, put its public key in `.sops.yaml` (`age: age1...`),
`sops -e -i environments/<env>-secrets.yaml`, keep `key.txt` in the password manager, and bootstrap with
`SOPS_AGE_KEY_FILE=key.txt DIGIT_ENV=<env> helmfile -l product=argocd apply`.

Private partner repo: add its credentials in the **secrets file** (an `argo-cd` block, like any service):

```yaml
argo-cd:
  configs:
    repositories:
      partner: {url: "https://github.com/<partner>/<repo>.git", username: x, password: "<token>"}
```

## The environment file

The **same layout as the existing DIGIT env files**: `global`, then one block per service; each
block is that chart's Helm values (overrides of its `values.yaml`). The secrets file has the same
layout (`cluster-configs.secrets.<name>`, `<service>: {...}`). Deployment wiring lives in one
separate section, `deployment`, and nowhere else.

```yaml
# ── Services: Helm values, one block per release (block name = release name) ──────────
global:
  domain: dev.partner.org                   # to every DIGIT chart
cluster-configs: {...}
kibana:
  enabled: false                            # drop a service: not deployed
workflow:
  chart-version: 3.1.7                      # another version than the product release
  image: {tag: v3.0.4-abc1234}              # its values, as in any env file
grievance: {...}                            # an own service's values (deployment.services)

# ── Deployment: what to deploy, from where (not Helm values) ──────────────────────────
deployment:
  helm-charts-ref: 9f1c2e7d...              # helm-charts tag or full commit SHA
  products:                                 # DIGIT products, from helm-charts
    backbone: {version: 3.1.0}              # a release: chart version of every chart in it
    core:
      version: 3.1.0
      charts:                               # swap a chart of the product
        notify: {chart: ./charts/notify}    #   local chart in this repo
        filestore: {chart: partner/filestore, version: 2.0.0}   # or from another repository
    lpms: {version: 3.0.0, namespace: lpms} # backbone's cluster-configs prepares the namespace
    studio:
      version: 3.0.0
      helmfile: ./helmfiles/studio.yaml.gotmpl   # replace the whole product helmfile
    health: {version: 3.0.0, enabled: false}     # uninstall the whole product
  repositories:                             # chart repos for swapped charts and own services
    - {name: partner, url: https://charts.partner.org}
  services:                                 # own charts, no helmfile needed
    grievance: {chart: partner/grievance, version: 1.2.0}
    reports: {chart: ./charts/reports, namespace: reports, needs: [egov/grievance]}
  helmfiles:                                # own helmfiles
    - {path: helmfiles/payments.yaml.gotmpl, values: {...}}
  argocd: {enabled: false}                  # see above
```

Order: argocd, backbone, core, the other products by name, `services`, then `helmfiles` in list
order. With Argo CD: the release label `wave` (backbone 0-3, core 4-6, other products
10-13, services 20, releases without a `wave` label 30, Argo CD itself 100: it already runs, and its
Ingress needs backbone's ingress-nginx).

### Override anything

| To change | Where | Effect |
|---|---|---|
| a service's values / image | its block: `<service>: {...}` | merged over the chart's `values.yaml` |
| drop a service of a product | `<service>: {enabled: false}` | uninstalled (Argo CD: no Application) |
| one chart's version | `<service>: {chart-version: <x.y.z>}` | instead of the product release's |
| a whole product's version | `deployment.products.<p>.version` | a release in `helmfile/products/<p>/v<major>/releases/` |
| one chart itself | `deployment.products.<p>.charts.<chart>: {chart: ./charts/x}` or `{chart: <repo>/<c>, version}` | same release name, namespace and order, your chart; values still from its block |
| add a chart to a product | the same, with a new chart name | backbone: namespace backbone, after cluster-configs |
| a whole product | `deployment.products.<p>.helmfile: ./helmfiles/<x>.yaml.gotmpl` | your helmfile gets the same `.Values` (`product`, `global`, every service block, `partnerDir`); label its releases `product: <p>` and a `wave` |
| the deployment logic | `deployment.helm-charts-ref` | |

A swapped chart gets what the original got: `global` + `namespace` (DIGIT common-based charts)
plus its block. **Adjust the block when you swap a chart**: its values (image tag, env, ...) were
written for the original chart and now go to yours, e.g. an `image.tag` meant for the DIGIT image.

### Onboard a new service

| The service is | Do |
|---|---|
| a packaged chart (Helm repo or OCI) | `deployment.services.<name>: {chart: <repo>/<chart> or oci://..., version}`, its repo in `deployment.repositories`, its values in a `<name>:` block |
| a chart in the partner repo | put it in `charts/<name>/`, `deployment.services.<name>: {chart: ./charts/<name>}`, values in a `<name>:` block |
| several releases with their own order, other repos | write `helmfiles/<name>.yaml.gotmpl`, add it to `deployment.helmfiles` |
| a DIGIT product chart (in helm-charts) | nothing to add: list the product, or `<service>.chart-version` for a chart newer than the release |

Every service gets `{global, namespace}` (DIGIT common-chart values); set `common: false` in its
`deployment.services` entry for a chart that rejects unknown values. Services are labelled
`product: services`, so `helmfile -l product=services apply` deploys only them, `-l service=<name>`
one of them.

A partner helmfile gets `global`, every service block, `repositories` and `partnerDir`, plus its
entry's `values`; its releases can read their values from their blocks (`.Values.<name>`). Chart
paths in it are relative to the helmfile itself. Give its releases a `wave` label for Argo CD
order. Release names must be unique in the environment (they name the Argo CD Applications and
the blocks).

### Secrets

`environments/<env>-secrets.yaml`, the same layout as the existing DIGIT secrets files: shared
Secrets in `cluster-configs.secrets.<name>`, a service's own secret values in its block. The entry
helmfile looks at the file:

| The file is | It is read |
|---|---|
| SOPS-encrypted (has a `sops:` key) | decrypted with helm-secrets + sops (cloud KMS, age, PGP: whatever `.sops.yaml` used). Argo CD decrypts it in its sidecar with the cloud identity in `deployment.argocd.sops` |
| not encrypted | as plain values: nothing to install or decrypt. For local tests and throw-away environments only; never commit it (anyone who can read the repo gets every password) |
| missing | no secrets |

Encrypt a plain file any time with `sops -e -i environments/<env>-secrets.yaml`; nothing else
changes. Without a cloud KMS, an age key works locally (`age-keygen`, `age: <public key>` in
`.sops.yaml`, `SOPS_AGE_KEY_FILE`).

#### Database roles: never give Keycloak the master user

| Secret | Role | Used by |
|---|---|---|
| `cluster-configs.secrets.db` | the database **master** user (Terraform's `db_username` / `db_password`) | every DIGIT service, Flyway, and Keycloak's `db-init` to log in |
| `cluster-configs.secrets.kc-db` | **Keycloak's own** role, e.g. `keycloak`, with its own random password | Keycloak |

Keycloak's `db-init` (core `keycloak` chart) logs in with `db` and runs
`CREATE ROLE` / `ALTER ROLE <kc-db.username> WITH PASSWORD <kc-db.password>` and creates the
Keycloak database. If `kc-db.username` is the master user with a different password, the first
Keycloak start silently **changes the master password**: from then on every service using `db`
fails with `password authentication failed for user "<master>"`, Keycloak sits in
`Init:CrashLoopBackOff` and `helmfile apply` hangs on keycloak.

Recovery, if it happened: set `kc-db` to its own role and apply cluster-configs **first** (the
crash-looping `db-init` would otherwise change the password again), then reset the master
password to the `db` one (log in with the old kc-db password: `ALTER ROLE <master> WITH PASSWORD
'...'`, or the cloud CLI, e.g. `aws rds modify-db-instance --master-user-password ...
--apply-immediately`), then delete the keycloak pod.

Also: fill `environments/<env>-secrets.yaml` (a copy of any `.example` template), not the template
itself: only `<env>-secrets.yaml` is loaded.

### Testing a helm-charts change

`DIGIT_HELM_CHARTS_DIR=/path/to/helm-charts` (a checkout) takes the place of
`deployment.helm-charts-ref` (person only). Or set `deployment.helm-charts-ref` to the PR branch;
pin a tag or full commit SHA for real environments.
