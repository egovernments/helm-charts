# registry

Configurable JSON registry (dynamic schemas + JSONB data) for DIGIT 3.0. Stores schema definitions and their JSONB records in PostgreSQL, with ID generation and optional Vault transit signing of audit logs.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `registry` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install registry digit3-core/registry -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
registry:
  log-level: "DEBUG"
  vault-required: "true"
  idgen-org-value: "REGISTRY"
```

Shared infrastructure endpoints (database, Kafka, Redis, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (schemas, topics, ID templates, Vault) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `registry` |
| `appType` | Runtime type | `java` |
| `httpPort` | Container + service port (`PORT`) | `8080` (from common) |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `registry` |
| `context-path` | `SERVER_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/registry` |

### Service

| Key | Env var | Description | Default |
|---|---|---|---|
| `log-level` | `LOGGING_LEVEL_ORG_DIGIT` | Log level of the `org.digit` loggers | `INFO` |

### Datasource / migrations

Migration runs in an init container.

| Key | Env var | Description | Default |
|---|---|---|---|
| `migration-locations` | `MIGRATION_FLYWAY_LOCATIONS` | App-level migration scripts | `classpath:db/migration` |
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` (init) / `TENANT_MIGRATION_SCHEMA_TABLE` (app) | Flyway history table | `registry_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Schema per tenant; `false` serves every tenant from `public` (app and init container) | `true` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL (`egov-service-host` / `account`) for tenant-migration's periodic reconcile, delete check and migrate-on-miss | from configmap |
| `schema-separation-topic` | `SCHEMA_SEPARATION_TOPIC` | Migration topic | `account-migration` |

### Kafka

| Key | Env var | Description | Default |
|---|---|---|---|
| `kafka-consumer-group` | `KAFKA_CONSUMER_GROUP` | Consumer group of the tenant-migration listeners | `registry-service` |

### Vault (audit-log signing)

Signing is on only when `VAULT_ADDRESS` and `VAULT_TOKEN` are set (not set by this chart; add them through `extraEnv.app`).

| Key | Env var | Description | Default |
|---|---|---|---|
| `vault-required` | `VAULT_REQUIRED` | Fail start-up when `VAULT_ADDRESS` or `VAULT_TOKEN` is missing | `false` |
| `vault-transit-mount` | `VAULT_TRANSIT_MOUNT` | Transit engine mount | `transit` |
| `vault-key-prefix` | `VAULT_KEY_PREFIX` | Key name prefix | `registry-` |

### IDGen

| Key | Env var | Description | Default |
|---|---|---|---|
| `idgenBaseUrl` | `IDGEN_BASE_URL` | IDGen base URL | `http://idgen:8080/idgen` |
| `idgen-template-id` | `IDGEN_TEMPLATE_ID` | ID template | `registryId` |
| `idgen-org-value` | `IDGEN_ORG_VALUE` | Org value used in IDs | `REGISTRY` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `otel-service-name` | `OTEL_SERVICE_NAME` | `registry` |
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` (common chart) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `egov-config` / `otel-exporter-otlp-endpoint` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/registry`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/registry)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/registry/values.yaml)
