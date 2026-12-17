# individual

Individual (person) registry for DIGIT 3.0

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `individual` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install individual digit3-core/individual -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
individual:
  log-level: "INFO"
  vault-enabled: "true"
  tracing-export-enabled: "true"
```

Shared infrastructure endpoints (database, Kafka, Redis, Vault, OpenTelemetry) and sibling-service hosts are **not** set here - they come from the `egov-config` and `egov-service-host` ConfigMaps and secrets managed by the `cluster-configs` chart. App-specific settings (topics, consumer groups, feature flags) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `individual` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0` |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `individuals` |
| `context-path` | `SERVER_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `/individuals` |
| `canonical-api-prefix` | `CANONICAL_API_PREFIX` | Canonical API path prefix | `canonical` |
| `log-level` | `LOGGING_LEVEL_ORG_DIGIT` | Log level of the `org.digit` loggers | `INFO` |

### Limits and cache

| Key | Env var | Description | Default |
|---|---|---|---|
| `bulk-max-records` | `BULK_MAX_RECORDS` | Most records one bulk request may carry | `100` |
| `search-max-page-size` | `SEARCH_MAX_PAGE_SIZE` | Largest page size a search may ask for | `100` |
| `config-cache-ttl` | `CONFIG_CACHE_TTL` | How long a tenant's config stays cached in Redis | `10m` |

### External services (IdGen)

| Key | Env var | Description | Default |
|---|---|---|---|
| `idgen-path` | `IDGEN_PATH` | IdGen generate endpoint path | `idgen/v3/generate` |
| `idgen-enabled` | `IDGEN_ENABLED` | Call IdGen for ID generation | `true` |
| `idgen-id-format` | `IDGEN_INDIVIDUAL_ID_FORMAT` | IdGen format name used for individual IDs | `individual` |

### Vault / PII encryption

| Key | Env var | Description | Default |
|---|---|---|---|
| `vault-enabled` | `VAULT_ENABLED` | Enable Vault-backed PII encryption | `true` |
| `events-encryption-enabled` | `EVENTS_ENCRYPTION_ENABLED` | Encrypt the personal data in published events too; the service refuses to start with this on and Vault off | `false` |

### PubSub topics

| Key | Env var | Default |
|---|---|---|
| `pubsub-enabled` | `PUBSUB_ENABLED` | `true` |
| `pubsub-type` | `PUBSUB_TYPE` | `kafka` |
| `topic-create-individual` | `PUBSUB_TOPIC_CREATE_INDIVIDUAL` | `individual-create-individual` |
| `topic-update-individual` | `PUBSUB_TOPIC_UPDATE_INDIVIDUAL` | `individual-update-individual` |
| `topic-delete-individual` | `PUBSUB_TOPIC_DELETE_INDIVIDUAL` | `individual-delete-individual` |
| `topic-upsert-config` | `PUBSUB_TOPIC_UPSERT_CONFIG` | `individual-upsert-config` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Schema per tenant; `false` serves every tenant from `public` | `true` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL (`egov-service-host` / `account`) for tenant-migration's periodic reconcile, delete check and migrate-on-miss | from configmap |
| `tenant-migration-consumer-group` | `TENANT_MIGRATION_CONSUMER_GROUP` | Migration consumer group | `individual-service` |

### Migrations (init container)

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` / `TENANT_MIGRATION_SCHEMA_TABLE` | Flyway history table | `individual_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace. The Vault AppRole secret is optional (not needed with `vault-enabled: "false"`); the `hmac-secret` secret is required, with Vault on or off, because the service refuses to start without `HMAC_SECRET`.

| Env var | Source |
|---|---|
| `IDGEN_HOST` | `egov-service-host` / `idgen` |
| `VAULT_HOST` | `egov-service-host` / `vault` |
| `VAULT_ROLE_ID` | secret `vault-approle` / `role-id` (optional) |
| `VAULT_SECRET_ID` | secret `vault-approle` / `secret-id` (optional) |
| `HMAC_SECRET` | secret `hmac-secret` / `hmac-secret` (required) |
| `REDIS_HOST` | `egov-config` / `redis-host` |
| `REDIS_PORT` | `egov-config` / `redis-port` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/individual`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/individual)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/individual/values.yaml)
