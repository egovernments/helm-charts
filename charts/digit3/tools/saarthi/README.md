# saarthi

Saarthi, a Slack ChatOps bot that pauses and reschedules DIGIT cluster scale-down/up by toggling Azure Automation schedules. Runs in Socket Mode (outbound WebSocket, no ingress or inbound port).

## Auth

No secrets are stored in the cluster. The pod's ServiceAccount carries a user-assigned managed identity client-id (`workloadIdentity.clientId`); the AKS `azure-wi` webhook injects the federated-token env, and `DefaultAzureCredential` uses it to read Slack tokens from Key Vault and to call the Automation API. The identity + its federated credential are provisioned in `infra-as-code/terraform/azure/devops-automation-hub` (DIGIT-DevOps).

## Deploy notes

- `workloadIdentity.clientId` must be set per environment (ArgoCD app parameter or env values).
- Pinned to the AKS system node pool via `nodeSelector.agentpool` + the `CriticalAddonsOnly` toleration.
- `persistence` (RWX azurefile) keeps `overrides.json` / `audit.jsonl` across restarts so a pending auto-restore is not lost.
- `global.mode: dev` so `image.tag` is honoured; bumped per release.

| Value | Default | Purpose |
|---|---|---|
| `image.tag` | `master-<sha>` | Saarthi image tag |
| `keyVaultName` | `saarthi-devops-kv-b79d` | Key Vault holding the Slack tokens |
| `workloadIdentity.clientId` | `""` | UAMI client-id (set per env) |
| `alertChannel` | `#devops-automation` | Slack channel for action notices |
| `persistence.storageClassName` | `azurefile-csi` | RWX class for state |
