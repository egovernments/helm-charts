# saarthi

Saarthi, a Slack ChatOps bot that pauses and reschedules DIGIT cluster scale-down/up by toggling Azure Automation schedules. Runs in Socket Mode (outbound WebSocket, no ingress or inbound port).

## Auth

- **Slack tokens**: from a k8s Secret `slackSecretName` (keys `bot-token` / `app-token`). No Key Vault. `keyVaultName` is an optional fallback for environments that still keep the tokens in Key Vault.
- **Azure Automation API**: via AKS **workload identity**, no secret. The ServiceAccount carries a user-assigned managed identity client-id (`workloadIdentity.clientId`); the `azure-wi` webhook injects the federated-token env and `DefaultAzureCredential` uses it. The identity + federated credential are provisioned in the `unified-dev-azure` terraform (DIGIT-DevOps, `unified-dev` branch).

## Deploy notes

- `workloadIdentity.clientId` must be set per environment (ArgoCD app parameter or env values).
- Pinned to the AKS system node pool via `nodeSelector.agentpool` + the `CriticalAddonsOnly` toleration.
- `persistence` (RWX azurefile) keeps `overrides.json` / `audit.jsonl` across restarts so a pending auto-restore is not lost.
- `global.mode: dev` so `image.tag` is honoured; bumped per release.

| Value | Default | Purpose |
|---|---|---|
| `image.tag` | `master-<sha>` | Saarthi image tag |
| `slackSecretName` | `saarthi-slack` | k8s Secret with keys `bot-token` / `app-token` |
| `workloadIdentity.clientId` | `""` | UAMI client-id (set per env) |
| `alertChannel` | `#devops-automation` | Slack channel for action notices |
| `persistence.storageClassName` | `azurefile-csi` | RWX class for state |
