# boundary

Administrative boundaries and hierarchies (GeoJSON) for DIGIT 3.0.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `boundary` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install boundary digit3-core/boundary -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
boundary:
  cache-type: "redis"
  otel-sampler-arg: "0.1"
```

Shared infrastructure endpoints (database, Kafka, Redis, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (topics, consumer groups, cache mode) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Env var | Description | Default |
|---|---|---|---|
| `replicas` | - | Number of pods | `1` |
| `image.repository` | - | Backend image name | `boundary` |
| `httpPort` | `HTTP_PORT` | Container + service port (app reads `HTTP_PORT`, not `SERVER_PORT`) | `8080` (from common) |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `boundary` |
| `context-path` | `SERVER_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/boundary` |

### App config

| Key | Env var | Description | Default |
|---|---|---|---|
| `cache-type` | `CACHE_TYPE` | Cache backend (`inmemory` or `redis`); `redis` uses `CACHE_REDIS_ADDR` | `inmemory` |
| `geo-search-enabled` | `GEO_SEARCH_ENABLED` (app and init) | Geo (lat/long) search; `true` needs a PostGIS database and applies the `/flyway/postgis` migrations | `false` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` (app and init) | Schema per tenant; `false` serves every tenant from `public` | `true` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL (`egov-service-host` / `account`) for tenant-migration's periodic reconcile, delete check and migrate-on-miss | from configmap |

### Migrations

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` (init) | Flyway history table | `boundary_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

### PubSub topics

| Key | Env var | Default |
|---|---|---|
| `pubsub-enabled` | `PUBSUB_ENABLED` | `true` |
| `pubsub-type` | `PUBSUB_TYPE` | `kafka` |
| `topic-create-boundary` | `PUBSUB_TOPIC_CREATE_BOUNDARY` | `boundary-create-boundary` |
| `topic-update-boundary` | `PUBSUB_TOPIC_UPDATE_BOUNDARY` | `boundary-update-boundary` |
| `topic-create-boundary-hierarchy` | `PUBSUB_TOPIC_CREATE_HIERARCHY` | `create-boundary-hierarchy` |
| `topic-update-boundary-hierarchy` | `PUBSUB_TOPIC_UPDATE_HIERARCHY` | `update-boundary-hierarchy` |
| `topic-create-boundary-relationship` | `PUBSUB_TOPIC_CREATE_RELATIONSHIP` | `create-boundary-relationship` |
| `topic-update-boundary-relationship` | `PUBSUB_TOPIC_UPDATE_RELATIONSHIP` | `update-boundary-relationship` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `otel-service-name` | `OTEL_SERVICE_NAME` | `boundary` |
| `otel-metrics-enabled` | `OTEL_METRICS_ENABLED` | `true` |
| `otel-sampler-arg` | `OTEL_TRACES_SAMPLER_ARG` | `1.0` |
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `CACHE_REDIS_ADDR` | `egov-config` / `redis-address` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `egov-config` / `otel-exporter-otlp-endpoint` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/boundary`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/boundary)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/boundary/values.yaml)
