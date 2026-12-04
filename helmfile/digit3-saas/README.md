# DIGIT SaaS master helmfile

[`helmfile.yaml.gotmpl`](helmfile.yaml.gotmpl) deploys the products an environment asks for, each
at a released version, from the product helmfiles in **egovernments/helm-charts**
([`../products`](../products)).

The environment file has the **same layout as the existing DIGIT env files** (`global` + one block
per service = that chart's Helm values; the secrets file likewise), plus one section,
`deployment`, that names **products and versions**, never paths:

```yaml
global:
  domain: saas.example.digit.org
cluster-configs: {...}               # service blocks: Helm values of each release
kong: {replicaCount: 2}
pgadmin: {enabled: false}            # not deployed
workflow: {chart-version: 3.1.5}     # another chart version than the release
deployment:
  helm-charts-ref: 9f1c2e7d...       # helm-charts tag or full commit SHA
  products:
    backbone: {version: 3.0.0}
    core:     {version: 3.0.0}
    studio:   {version: 3.0.0, namespace: studio}
    health:   {version: 3.0.0, enabled: false}     # uninstalled
```

The master helmfile turns `studio: {version: 3.0.0}` into
`git::https://github.com/egovernments/helm-charts.git@helmfile/products/studio/v3/helmfile.yaml.gotmpl?ref=<helm-charts-ref>`.
The repo is fixed in the file, so product helmfiles can only come from helm-charts.

With `deployment.argocd.enabled`, Argo CD runs these same helmfiles itself, one Application per release
([`argocd/`](argocd); partner setup: [DIGIT-DevOps `saas-partner-template/`](https://github.com/egovernments/DIGIT-DevOps/tree/master/saas-partner-template)).

In `deployment`, an environment can also swap a chart (`products.<product>.charts`), replace a
whole product helmfile (`products.<product>.helmfile`), and deploy its own charts (`services`, see
[`services.yaml.gotmpl`](services.yaml.gotmpl)) and its own helmfiles (`helmfiles`).

Full example: [`example-env.yaml`](example-env.yaml).

## Where it runs from

| | |
|---|---|
| **A partner repo** (only environment files + infra-as-code) | Copy [`partner/helmfile.yaml.gotmpl`](partner/helmfile.yaml.gotmpl), unchanged. It loads this master helmfile from helm-charts at the environment's `helm-charts-ref`. Layout, overrides, onboarding, manual and Argo CD deployment: the partner template in DIGIT-DevOps, [`saas-partner-template/`](https://github.com/egovernments/DIGIT-DevOps/tree/master/saas-partner-template). |
| **Here** (helm-charts) | `DIGIT_ENV_FILE=... helmfile list`. `deployment.helm-charts-ref: local` uses this checkout's product helmfiles (testing a helm-charts PR). |

Either way, upgrading a product is a one-line change of its `version` in the environment file.
Upgrading the product helmfiles themselves (a new release added in helm-charts) also needs
`helm-charts-ref` moved to a commit that has it.

## Run

```bash
export DIGIT_ENV_FILE=/path/to/<env>.yaml
export DIGIT_SECRETS_FILE=/path/to/<env>-secrets.yaml    # optional; SOPS, needs helm-secrets
helmfile list                       # products, their releases and chart versions
helmfile -l product=studio diff     # one product
helmfile apply
```

Order: **backbone**, **core**, then the other products by name. Values per release:

- the release's block in the env file (`<release>: {...}`) is merged over the chart's defaults;
  `<release>.enabled: false` leaves it out, `<release>.chart-version` overrides the release's version;
- `global` goes to every DIGIT chart (with its namespace);
- secrets: the same layout in the secrets file (`cluster-configs.secrets.<name>`, `<release>: {...}`).

## OpenBao (Vault API) - automatic

Backbone installs OpenBao (namespace `openbao`). With openbao chart 3.1.0+ its **bootstrap Job** makes it
ready in the same `helmfile apply` / Argo CD sync, before core starts: init once, unseal, transit,
policy `digit-transit`, AppRole `digit-services` (chart README "Bootstrap Job"). The environment gives:

1. **The services' AppRole credentials**, two random values in the secrets file, like any other Secret.
   Backbone copies the Secret to `egov`, every product namespace and `openbao` (where the Job registers it):
   ```yaml
   cluster-configs:
     secrets:
       vault-approle: {namespace: [egov], role-id: <random>, secret-id: <random>}
   ```
2. **A seal** (`openbao:` block), one of:

   | Where | Values | Unseals after a restart |
   |---|---|---|
   | AWS / Azure / GCP | `openbao.seal: \| seal "awskms" {...}` (`azurekeyvault`, `gcpckms`) + the cloud identity on `openbao.serviceAccount` / `podLabels` | by itself (KMS) |
   | Data centre with a central OpenBao/Vault | `openbao.seal: \| seal "transit" {...}` | by itself |
   | **SDC / on-prem, no KMS** | `openbao.staticSeal.secretName: openbao-static-key` + in the secrets file `cluster-configs.secrets.openbao-static-key: {namespace: [openbao], key: <32 characters: openssl rand -hex 16>}` | by itself (static key) |
   | Dev / test | nothing (Shamir) | from the Job's init Secret |

3. Afterwards: copy Secret `openbao/openbao-init` (root token + recovery/unseal key) to the operators'
   password manager; it may then be deleted (the Job then skips transit/AppRole changes).

`openbao: {bootstrap: {enabled: false}}` = do it all by hand (`bao operator init`, unseal, transit, AppRole).

## Not covered yet

- Monitoring (Prometheus, Loki, Grafana, ...): upstream charts, not a product here yet.
- **To do, once every product's charts are updated:** draft product releases automatically.
  After `release.yaml` publishes charts of a product, a follow-up job opens a PR adding the next
  release file (`helmfile/products/<product>/v<major>/releases/<next>.yaml`: the latest one with
  the new chart versions; patch release, or minor for a `release:major` chart). Never auto-merged:
  tested on a dev environment, then merged. Until then, release files are added by hand.
