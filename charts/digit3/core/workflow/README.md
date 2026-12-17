# workflow

Configurable workflow / state-machine engine for DIGIT 3.0. Drives business processes and their state transitions from PostgreSQL-stored definitions, publishing lifecycle events to Kafka.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `workflow` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install workflow digit3-core/workflow -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
workflow:
  log-level: "DEBUG"
  wf-inbox-assigned-only: "true"
```

Shared infrastructure endpoints (database, Kafka, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (topics, consumer groups) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `workflow` |
| `appType` | Runtime type | `java` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `workflow` |
| `context-path` | `CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/workflow` |

### Service

| Key | Env var | Description | Default |
|---|---|---|---|
| `log-level` | `LOGGING_LEVEL_ORG_DIGIT` | Log level of the service's own `org.digit` loggers | `INFO` |
| `wf-inbox-assigned-only` | `WF_INBOX_ASSIGNEDONLY` | Restrict inbox to assigned items | `false` |

### Datasource / migrations

The public schema is migrated by the init container; tenant schemas by the app's tenant-migration library.

| Key | Env var | Description | Default |
|---|---|---|---|
| `migration-locations` | `MIGRATION_FLYWAY_LOCATIONS` | Tenant-schema migration scripts (tenant-migration `flyway-locations`) | `classpath:db/migration` |
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` (init) / `MIGRATION_SCHEMA_TABLE` (app) | Flyway history table | `workflow_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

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
| `schema-separation-topic` | `SCHEMA_SEPARATION_TOPIC` | Account's tenant-create topic (tenant-migration `topic`) | `account-migration` |

### Kafka

| Key | Env var | Description | Default |
|---|---|---|---|
| `kafka-consumer-group` | `KAFKA_CONSUMER_GROUP` | tenant-migration consumer group | `workflow-service` |

### PubSub topics

| Key | Env var | Default |
|---|---|---|
| `pubsub-enabled` | `PUBSUB_ENABLED` | `true` |
| `topic-create-process` | `PUBSUB_TOPIC_CREATE_PROCESS` | `workflow-create-process` |
| `topic-update-process` | `PUBSUB_TOPIC_UPDATE_PROCESS` | `workflow-update-process` |
| `topic-delete-process` | `PUBSUB_TOPIC_DELETE_PROCESS` | `workflow-delete-process` |
| `topic-create-state` | `PUBSUB_TOPIC_CREATE_STATE` | `workflow-create-state` |
| `topic-update-state` | `PUBSUB_TOPIC_UPDATE_STATE` | `workflow-update-state` |
| `topic-delete-state` | `PUBSUB_TOPIC_DELETE_STATE` | `workflow-delete-state` |
| `topic-create-action` | `PUBSUB_TOPIC_CREATE_ACTION` | `workflow-create-action` |
| `topic-update-action` | `PUBSUB_TOPIC_UPDATE_ACTION` | `workflow-update-action` |
| `topic-delete-action` | `PUBSUB_TOPIC_DELETE_ACTION` | `workflow-delete-action` |
| `topic-create-escalation-config` | `PUBSUB_TOPIC_CREATE_ESCALATION_CONFIG` | `workflow-create-escalation-config` |
| `topic-update-escalation-config` | `PUBSUB_TOPIC_UPDATE_ESCALATION_CONFIG` | `workflow-update-escalation-config` |
| `topic-delete-escalation-config` | `PUBSUB_TOPIC_DELETE_ESCALATION_CONFIG` | `workflow-delete-escalation-config` |
| `topic-transition` | `PUBSUB_TOPIC_TRANSITION` | `workflow-transition` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `otel-service-name` | `OTEL_SERVICE_NAME` | `workflow` |
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` (common chart) |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/workflow`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/workflow)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/workflow/values.yaml)
