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

A new server starts uninitialised and sealed (not Ready until unsealed).

| Setup | Values | How it unseals |
|-------|--------|----------------|
| Production | `seal: \| seal "azurekeyvault" { ... }` (or `awskms`, `gcpckms`, `transit`) + a cloud identity on `serviceAccount`/`podLabels` | By itself, through the KMS key. Initialise once with `bao operator init -recovery-shares=5 -recovery-threshold=3`. |
| Dev / one-click | `autoUnseal.secretName: openbao-unseal` | A postStart hook reads the key from that Secret on every start. The one-click `openbao-bootstrap.sh` initialises the server and writes the Secret. |

Then enable transit + AppRole and create the `digit-services` role (the one-click bootstrap script does
this; see `helmfile/digit3-one-click/scripts/openbao-bootstrap.sh`). Inside the pod the CLI is `bao`
(`BAO_ADDR` is set).

## Clouds

The chart is the same on every cloud; only values change.

| | AWS (EKS) | Azure (AKS) | GCP (GKE) | On-prem / any |
|---|---|---|---|---|
| `persistence.storageClass` | `""` (default class) or e.g. `gp3` | `""` or e.g. `managed-csi` | `""` or e.g. `standard-rwo` | `""` |
| `seal` | `seal "awskms" {region, kms_key_id}` | `seal "azurekeyvault" {tenant_id, vault_name, key_name}` | `seal "gcpckms" {project, region, key_ring, crypto_key}` | `seal "transit"` or Shamir |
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
| `autoUnseal.secretName` / `secretKey` | `""` / `unseal-key` | Dev only: unseal key Secret for the postStart hook |
| `serviceAccount.annotations`, `podLabels` | `{}` | Cloud identity for a KMS seal |
| `ingress.enabled` / `host` | `false` / `""` | UI + API on its own host |
