# schema-registry

DIGIT 3.0 schema registry: versioned JSON Schemas and their UI configs per `moduleCode + entityCode`, with lifecycle events on every change.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `schema-registry` (+ `schema-registry-db` migration init image) |

This is the core service from digit3 `src/services/schema-registry`. It is not the `lpms/schema-registry` chart, which runs license-certificate's build of the same image name (`v*` / `dev-*` tags); this chart's tags are digit3 `master-*` builds.

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install schema-registry digit3-core/schema-registry -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
schema-registry:
  topic-create-schema: "schema-registry-create"
  tracing-export-enabled: "true"
```

Shared infrastructure endpoints (database, Kafka, Redis, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. The Account host comes from `egov-service-host`.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `schema-registry` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0` |
| `resources` | Container requests/limits | requests `150m` / `512Mi`, limits `1` / `1Gi` |
| `healthChecks.enabled` | Liveness/readiness on `/schema/health` | `true` |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `schema` |
| `context-path` | `SERVER_CONTEXT_PATH` | Servlet context path; blank uses `/<ingress.context>` | `""` |

Every route is `protected` at the gateway; the service has no public paths.

### Kafka

| Key | Env var | Default |
|---|---|---|
| `topic-create-schema` | `SCHEMA_REGISTRY_CREATE_TOPIC` | `schema-registry-create` |
| `topic-update-schema` | `SCHEMA_REGISTRY_UPDATE_TOPIC` | `schema-registry-update` |
| `topic-delete-schema` | `SCHEMA_REGISTRY_DELETE_TOPIC` | `schema-registry-delete` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Schema per tenant; `false` serves every tenant from `public` | `true` |
| `tenant-migration-consumer-group` | `TENANT_MIGRATION_CONSUMER_GROUP` | Migration consumer group | `schema-registry` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL for tenant-migration's reconcile, delete check and migrate-on-miss | `egov-service-host` / `account` |

### Migrations (init container)

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` / `TENANT_MIGRATION_SCHEMA_TABLE` | Flyway history table | `schema_registry_schema` |
| `dbSchema` | `FLYWAY_SCHEMAS` / `FLYWAY_DEFAULT_SCHEMA` (init) | Schema the init container migrates first. Tenant schemas are migrated separately (on init and by the app on `account-migration`) | `public` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `SPRING_DATASOURCE_URL` / `_USERNAME` / `_PASSWORD` | `egov-config` / `db-url`, secret `db` (common chart) |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` (common chart) |
| `REDIS_HOST` / `REDIS_PORT` | `egov-config` / `redis-host`, `redis-port` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | `egov-service-host` / `account` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/schema-registry`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/schema-registry)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/schema-registry/values.yaml)
