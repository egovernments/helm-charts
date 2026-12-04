# openbao (digit3/backbone)

[OpenBao](https://openbao.org) (MPL-2.0), the Linux Foundation fork of Vault, for DIGIT. It replaces
the `vault` chart (HashiCorp Vault is BUSL-1.1) so DIGIT 3.0 ships under Apache-2.0.

- **Shape:** one StatefulSet pod, integrated Raft storage on a PVC, Services `openbao` (API, 8200) and
  `openbao-internal` (headless). Object names do not depend on the release name.
- **API:** OpenBao keeps the Vault HTTP API. DIGIT uses transit encrypt/decrypt (single and batch),
  sign/verify, key create/read and AppRole login (individual, otp, registry, cdc-audit, employee-onboarding).
  Ciphertext keeps the `vault:v1:` prefix.

## Install

```bash
helm repo add digit3-backbone https://helm.digit.org/digit3/backbone
helm repo update
helm install openbao digit3-backbone/openbao -n openbao --create-namespace -f <environment-values>.yaml
```

Then point the services at it: cluster-configs `egov-service-host.vault: http://openbao.openbao:8200/`
(and cdc-audit `cdc-vault-base-url`). The AppRole Secret keeps its name, `vault-approle`.

## Initialise and unseal

A new server starts uninitialised and sealed (not Ready until unsealed). Pick a seal, then either let
the **bootstrap Job** do the rest (`bootstrap.enabled: true`) or do it by hand.

| Seal | Values | Unseals after a restart |
|------|--------|-------------------------|
| Cloud KMS (production on a cloud) | `seal: \| seal "awskms" { ... }` (or `azurekeyvault`, `gcpckms`) + the cloud identity on `serviceAccount` / `podLabels` | by itself, through the KMS key |
| Transit (another OpenBao/Vault, e.g. a central one in a data centre) | `seal: \| seal "transit" { ... }` | by itself, through the other server |
| **Static key** (SDC / on-prem, no KMS) | `staticSeal.secretName: openbao-static-key` (a Secret with a 32-character key, e.g. `openssl rand -hex 16`) | by itself, from the key Secret |
| Shamir (dev/test) | none (default); with the bootstrap Job the unseal key goes to `bootstrap.initSecret` | the postStart hook, from the unseal-key Secret |

### Bootstrap Job (`bootstrap.enabled: true`)

Runs after every install/upgrade, as a Helm post-install/post-upgrade hook and an Argo CD Sync hook, so
`helm`/`helmfile` and Argo CD behave the same. It talks only to the OpenBao and Kubernetes APIs, so it is
the same on every cloud and on-prem. Idempotent:

1. waits for the API; **initialises once** (Shamir: 1 unseal key; KMS/transit/static: 1 recovery key) and
   stores `root-token` + `unseal-key`/`recovery-key` in Secret `bootstrap.initSecret` (`openbao-init`);
2. Shamir: unseals (and the server unseals itself from that Secret on every restart);
3. enables **transit** and **AppRole**, writes policy `digit-transit` and role `digit-services` with the
   `role-id`/`secret-id` of Secret `bootstrap.approleSecret` (`vault-approle`) in this namespace: the same
   credentials the DIGIT services read, created by cluster-configs from the secrets file. A changed
   secret-id there is registered on the next run.

Copy the `openbao-init` Secret to the operators' password manager. It may then be deleted: the Job then
skips step 3 (re-create it with `root-token` to let the Job manage transit/AppRole again). A server
initialised by hand (no `openbao-init`) is left alone apart from step 2.

Images: the OpenBao image (init, setup) and `registry.k8s.io/kubectl` (stores the Secret; Apache-2.0).
Mirror both for air-gapped clusters (`bootstrap.kubectlImage`).

### By hand

`bao operator init` inside the pod (`BAO_ADDR` is set; CLI `bao`), keep the keys, unseal (Shamir), then
enable transit + AppRole and the `digit-services` role (commands: helm-charts
`helmfile/digit3-saas/README.md`, "Vault / OpenBao").

## Clouds

The chart is the same on every cloud; only values change.

| | AWS (EKS) | Azure (AKS) | GCP (GKE) | On-prem / any |
|---|---|---|---|---|
| `persistence.storageClass` | `""` (default class) or e.g. `gp3` | `""` or e.g. `managed-csi` | `""` or e.g. `standard-rwo` | `""` |
| `seal` | `seal "awskms" {region, kms_key_id}` | `seal "azurekeyvault" {tenant_id, vault_name, key_name}` | `seal "gcpckms" {project, region, key_ring, crypto_key}` | `seal "transit"`, `staticSeal`, or Shamir |
| identity | `serviceAccount.annotations`: `eks.amazonaws.com/role-arn` (KMS Encrypt/Decrypt/DescribeKey) | `serviceAccount.annotations`: `azure.workload.identity/client-id` + `podLabels`: `azure.workload.identity/use: "true"` (Key Vault Crypto User) | `serviceAccount.annotations`: `iam.gke.io/gcp-service-account` (Cloud KMS CryptoKey Encrypter/Decrypter) | - |
| `ingress.className` | `nginx` (or `alb`) | `nginx` | `nginx` (or `gce`) | `nginx` |

Full examples are in `values.yaml` next to `seal`.

## Switching from the vault chart

Moving existing transit keys from Vault is out of scope of this chart. A new OpenBao has new keys, so
data encrypted by the old Vault cannot be decrypted until the keys are migrated (export/import with the
transit `exportable` keys, or keep Vault running read-only for the old data). After the switch,
uninstall the old `vault` release (`helmfile sync` leaves it running).

## Values

| Key | Default | Meaning |
|-----|---------|---------|
| `image.repository` / `image.tag` | `openbao/openbao` / appVersion | Server image |
| `persistence.size` / `storageClass` | `10Gi` / cluster default | Raft data volume |
| `seal` | `""` (Shamir) | Seal stanza (HCL) added to the config |
| `extraConfig` | `""` | More server config (HCL) |
| `staticSeal.secretName` / `secretKey` / `keyId` | `""` / `key` / `"1"` | Static-key seal: auto-unseal from a 32-byte key Secret (no KMS) |
| `autoUnseal.secretName` / `secretKey` | `""` / `unseal-key` | Shamir: unseal key Secret for the postStart hook (default with the bootstrap Job: `bootstrap.initSecret`) |
| `bootstrap.enabled` | `false` | Bootstrap Job: init, unseal, transit + AppRole (above) |
| `bootstrap.initSecret` / `approleSecret` | `openbao-init` / `vault-approle` | Init output / services' AppRole credentials (this namespace) |
| `bootstrap.policy` / `role` / `tokenTtl` / `tokenMaxTtl` | `digit-transit` / `digit-services` / `720h` / `2160h` | AppRole setup |
| `bootstrap.kubectlImage` | `registry.k8s.io/kubectl:v1.35.0` | Stores the init Secret |
| `serviceAccount.annotations`, `podLabels` | `{}` | Cloud identity for a KMS seal |
| `ingress.enabled` / `host` | `false` / `""` | UI + API on its own host |
