# DIGIT 3.0 one-click helmfiles

The helmfiles of the DIGIT one-click install on Azure. They deploy DIGIT core 3.0 with its backbone and monitoring from the charts in this repository (https://helm.digit.org) and community charts.

DIGIT Core is Apache-2.0, so everything installed by default is too: Valkey (BSD-3-Clause) instead of Redis, SeaweedFS (Apache-2.0) instead of MinIO, OpenBao (MPL-2.0) instead of Vault. Grafana and Loki (AGPL-3.0) are an optional, separate package (see below).

They are **not** used on their own. The one-click workflow in
[egovernments/DIGIT-DevOps](https://github.com/egovernments/DIGIT-DevOps) (`.github/workflows/digit_install.yml`, guide `one-click/README.md`) checks out this folder at a pinned ref. That ref is `helmfiles_ref` in the team's `one-click/input.yaml`.

## Inputs: only the team's one-click files

| Variable | File (in the team's DIGIT-DevOps fork) |
|---|---|
| `DIGIT_ENV_FILE` | `one-click/<env>.yaml` (egov-demo layout: `global`, one block per release), with its placeholders filled by `scripts/render-env.sh` from `one-click/input.yaml` (domain, email, environment) and the Terraform database (`DB_HOST`, `DB_NAME`) |
| `DIGIT_SECRETS_FILE` | `one-click/<env>-secrets.yaml` (SOPS; `cluster-configs.secrets.*`) |

Each release gets its own block as Helm values. Releases built on the DIGIT common chart also get `global`, with their namespace.

## Layout

| Path | What it is |
|---|---|
| `digit-helmfile.yaml.gotmpl` | main helmfile: the platform layers in order (backbone, core, monitoring, then the optional observability layer) |
| `products.yaml.gotmpl` | team **products** (layer 4, deployed separately): one helmfile per entry under `products` in the env file, from `products/<name>/` or the team's own repo. See [products/README.md](products/README.md) |
| `products/` | product helmfiles kept here, the product contract, `_example/` |
| `helmfiles/_environment.yaml.gotmpl` | shared base: the two env files + Helm defaults |
| `helmfiles/backbone.yaml.gotmpl` | cluster-configs, cert-manager, ingress-nginx, valkey, kafka-kraft, seaweedfs, openbao, elasticsearch, kibana, pgadmin (when the env file has a `pgadmin` block) |
| `helmfiles/core.yaml.gotmpl` | keycloak, kong, and every env-file block with a `chart-version` that is not a platform release (the DIGIT services) |
| `helmfiles/monitoring.yaml.gotmpl` | kube-prometheus-stack, opentelemetry-collector, jaeger, blackbox exporter (all Apache-2.0) |
| `helmfiles/observability.yaml.gotmpl` | **optional, AGPL-3.0:** grafana, loki. Installs nothing unless the env file sets `observability.enabled: true` |
| `helmfiles/argocd.yaml.gotmpl` | Argo CD itself (Argo CD mode) with the `digit-helmfile` plugin |
| `scripts/openbao-bootstrap.sh` | initialises and unseals OpenBao, enables transit + AppRole, writes `egov/vault-approle` (postsync hook + workflow) |
| `scripts/vault-bootstrap.sh` | compatibility shim for workflows that still call it: runs `openbao-bootstrap.sh openbao <core-ns>` |
| `scripts/argocd-plugin.sh` | Argo CD plugin: the root apps (`digit` = platform, `digit-products` = products) give one Application per release; each release is rendered with `helmfile template` |
| `scripts/render-env.sh` | fills `<domain> <email> <env> <db_host> <db_name>` in the env file at deploy time (workflow and Argo CD plugin) |

## Environment file: Apache-2.0 backbone

The backbone needs these blocks (instead of `redis`, `minio`, `vault`, which are no longer deployed):

```yaml
valkey:
  chart-version: 3.0.0
seaweedfs:
  chart-version: 3.0.0
  auth:
    existingSecret: minio        # filestore's S3 keys (cluster-configs.secrets.minio, namespaces egov + backbone)
  provisioning:
    buckets:
      - name: digit-filestore
openbao:
  chart-version: 3.0.0
```

filestore then uses `s3-endpoint: "seaweedfs.backbone:8333"` and `s3-use-ssl: "false"`; cluster-configs (from helm-charts #191 on)
points `redis-host` and `vault` at Valkey and OpenBao. Existing data is not migrated (Vault transit keys,
MinIO objects). After the switch, uninstall the old releases, which helmfile leaves running:
`helm -n backbone uninstall redis minio`, `helm -n vault uninstall vault`.

## Optional observability package (AGPL-3.0)

Grafana (chart 7.3.0, Grafana 10.3.1) and Loki (chart 6.6.4, Loki 3.0.0) are AGPL-3.0 and not part of DIGIT
Core. They are in their own layer, `helmfiles/observability.yaml.gotmpl`, which installs nothing unless the
environment file opts in:

```yaml
observability:
  enabled: true
grafana: {chart-version: 7.3.0, ...}
loki: {chart-version: 6.6.4, ...}
```

The images come from Grafana Labs (upstream); eGov does not mirror them. Loki keeps its data on its own volume:
`minio.enabled` is always false, so it never brings MinIO back. Dashboards and data sources loaded through
Grafana's normal configuration are not modifications of Grafana; patching Grafana or adding custom plugins needs a
separate licence review. Metabase (AGPL-3.0) is not deployed by these helmfiles.

## Run by hand

```bash
export DIGIT_ENV_FILE=/path/to/<env>.yaml DIGIT_SECRETS_FILE=/path/to/<env>-secrets.yaml
helmfile -f digit-helmfile.yaml.gotmpl template          # or apply
helmfile -f helmfiles/core.yaml.gotmpl apply -l name=workflow
```

Needs helmfile 1.x, Helm with the helm-secrets plugin, and sops able to decrypt the secrets file.

This folder is not a chart: chart CI and the release form ignore it. Changes are pinned per environment by `helmfiles_ref` (input.yaml), so a commit here doesn't change any running environment until a team moves its ref.
