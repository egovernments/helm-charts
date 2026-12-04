# DIGIT SaaS master helmfile

[`helmfile.yaml.gotmpl`](helmfile.yaml.gotmpl) deploys the products an environment asks for, each
at a released version, from the product helmfiles in **egovernments/helm-charts**
([`../products`](../products)).

An environment file names a **product and a version**, never a path:

```yaml
helm-charts-ref: 9f1c2e7d...        # helm-charts tag or full commit SHA (the product helmfiles' version)
global:
  domain: saas.example.digit.org
products:
  backbone: {version: 3.0.0, values: {...}}
  core:     {version: 3.0.0, values: {kong: {replicaCount: 2}}}
  studio:   {version: 3.0.0, namespace: studio}
  health:   {version: 3.0.0, enabled: false}     # uninstalled
```

The master helmfile turns `studio: {version: 3.0.0}` into
`git::https://github.com/egovernments/helm-charts.git@helmfile/products/studio/v3/helmfile.yaml.gotmpl?ref=<helm-charts-ref>`.
The repo is fixed in the file, so product helmfiles can only come from helm-charts.

With `argocd.enabled`, Argo CD runs these same helmfiles itself, one Application per release
([`argocd/`](argocd), [`partner/README.md`](partner/README.md)).

Besides the products, an environment can override single chart versions or swap a chart
(`products.<product>.charts`), replace a whole product helmfile (`products.<product>.helmfile`),
and deploy its own charts (`services`, see
[`services.yaml.gotmpl`](services.yaml.gotmpl)) and its own helmfiles (`helmfiles`).

Full example: [`example-env.yaml`](example-env.yaml).

## Where it runs from

| | |
|---|---|
| **A partner repo** (only environment files + infra-as-code) | Copy [`partner/helmfile.yaml.gotmpl`](partner/helmfile.yaml.gotmpl), unchanged. It loads this master helmfile from helm-charts at the environment's `helm-charts-ref`. Layout, overrides, onboarding new services: [`partner/README.md`](partner/README.md). |
| **Here** (helm-charts) | `DIGIT_ENV_FILE=... helmfile list`. `helm-charts-ref: local` uses this checkout's product helmfiles (testing a helm-charts PR). |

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

- `values` of the product (`products.<product>.values.<chart>`) are merged over the chart's defaults;
- `charts` of the product (`products.<product>.charts.<chart>: <version>`) override the release's chart versions;
- `global` goes to every product;
- secrets: the same layout in the secrets file (`products.<product>.values.<chart>...`).

## Vault / OpenBao (production setup)

backbone 3.1.0+ installs OpenBao (namespace `openbao`, pod `openbao-0`, CLI `bao`, same API and
steps; chart value `openbao.seal`) instead of Vault. The backbone product installs Vault but never initialises it or keeps its keys in the cluster.
Once per environment:

1. **Auto-unseal** with the cloud's KMS, in the environment file (chart README "Auto-unseal"):
   ```yaml
   products:
     backbone:
       values:
         vault:
           server:
             seal:
               type: azurekeyvault            # or awskms / gcpckms / transit
               azurekeyvault: {tenantId: ..., vaultName: ..., keyName: ...}
   ```
   Bind the Vault service account to a cloud identity with unwrap/decrypt rights on that key.
2. **Initialise** after the first deploy. The recovery keys and root token go to the operators
   (a password manager), never to the cluster or Git:
   ```bash
   kubectl -n vault exec -it vault-0 -- vault operator init -recovery-shares=5 -recovery-threshold=3
   ```
3. **AppRole for the DIGIT services** (otp and individual use Vault transit), logged in with the
   root token:
   ```bash
   vault secrets enable transit
   vault auth enable approle
   vault policy write digit-transit - <<'EOF'
   path "transit/encrypt/*"     { capabilities = ["create","update"] }
   path "transit/decrypt/*"     { capabilities = ["update"] }
   path "transit/sign/*"        { capabilities = ["create","update"] }
   path "transit/verify/*"      { capabilities = ["create","update"] }
   path "transit/keys/*"        { capabilities = ["create","read","update","list","delete"] }
   path "auth/token/renew-self" { capabilities = ["update"] }
   EOF
   vault write auth/approle/role/digit-services token_policies=digit-transit token_ttl=720h token_max_ttl=2160h
   vault read -field=role_id auth/approle/role/digit-services/role-id
   vault write -f -field=secret_id auth/approle/role/digit-services/secret-id
   ```
   Put both into the **secrets file**; cluster-configs creates the `egov/vault-approle` Secret:
   ```yaml
   products:
     backbone:
       values:
         cluster-configs:
           secrets:
             vault-approle: {role-id: ..., secret-id: ...}
   ```
   Then revoke the root token (`vault token revoke <root-token>`).

## Not covered yet

- Monitoring (Prometheus, Loki, Grafana, ...): upstream charts, not a product here yet.
- **To do, once every product's charts are updated:** draft product releases automatically.
  After `release.yaml` publishes charts of a product, a follow-up job opens a PR adding the next
  release file (`helmfile/products/<product>/v<major>/releases/<next>.yaml`: the latest one with
  the new chart versions; patch release, or minor for a `release:major` chart). Never auto-merged:
  tested on a dev environment, then merged. Until then, release files are added by hand.
