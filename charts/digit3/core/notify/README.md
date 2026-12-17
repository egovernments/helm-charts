# notify

Multi-channel notifications (SMS, email, WhatsApp, push).

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `notify` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install notify digit3-core/notify -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
notify:
  log-level: "INFO"
  gmail-from-name: "eGov Foundation"
  smscountry-sender-id: ""
```

Shared infrastructure endpoints (database, Kafka, Keycloak, OpenTelemetry) and the email/SMS provider credentials are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (consumer groups, provider names/URLs) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `notify` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM memory flags (`JAVA_TOOL_OPTIONS`) | `-XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0` |
| `initContainers.dbMigration.schemaTable` | Flyway history table (`SCHEMA_TABLE` / `TENANT_MIGRATION_SCHEMA_TABLE`) | `notify_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `notify` |
| `context-path` | `SERVER_SERVLET_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/notify` |

### Service

| Key | Env var | Description | Default |
|---|---|---|---|
| `log-level` | `LOGGING_LEVEL_ORG_DIGIT_NOTIFY` | App log level | `INFO` |

`SPRING_FLYWAY_ENABLED` (`false`: the init container migrates), `MANAGEMENT_ENDPOINTS_WEB_BASE_PATH` (`/`), `APP_TIMEZONE` and `SPRING_KAFKA_BOOTSTRAP_SERVERS` come from the common chart.

### Providers (email / SMS)

Provider credentials are platform-sourced (see below). Jars are baked into the image and read at `/providers` (`NOTIFY_PLUGINS_DIR`).

| Key | Env var | Description | Default |
|---|---|---|---|
| `gmail-from-name` | `GMAIL_FROM_NAME` | Email sender display name | `eGov Foundation` |
| `smscountry-api-url` | `SMSCOUNTRY_API_URL` | SMS provider API URL | `http://api.smscountry.com/SMSCwebservice_bulk.aspx` |
| `smscountry-sender-id` | `SMSCOUNTRY_SENDER_ID` | SMS sender id; blank lets the gateway apply the registered sender header | `""` |

### Management / actuator

| Key | Env var | Description | Default |
|---|---|---|---|
| `management-exposure-include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | Exposed actuator endpoints | `health,info` |
| `metrics-export-enabled` | `MANAGEMENT_DEFAULTS_METRICS_EXPORT_ENABLED` | Export metrics | `false` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Schema per tenant (consume tenant-migration events); `false` serves every tenant from `public` | `true` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL (`egov-service-host` / `account`) for tenant-migration's periodic reconcile, delete check and migrate-on-miss | from configmap |
| `tenant-migration-consumer-group` | `TENANT_MIGRATION_CONSUMER_GROUP` | Migration consumer group | `notify-service` |

### Kafka

| Key | Env var | Description | Default |
|---|---|---|---|
| `pubsub-type` | `PUBSUB_TYPE` | PubSub backend (brokers from the common chart's `SPRING_KAFKA_BOOTSTRAP_SERVERS`) | `kafka` |
| `kafka-consumer-group` | `KAFKA_CONSUMER_GROUP` | Consumer group | `notify-service` |

### Notification topics

| Key | Env var | Default |
|---|---|---|
| `topic-send-enabled` | `NOTIFY_TOPIC_SEND_ENABLED` | `true` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` (common chart) |
| `APP_TIMEZONE` | `egov-config` / `timezone` (common chart) |
| `KEYCLOAK_BASE_URL` | `egov-config` / `keycloak-base-url` (JWKS for the platform-operator check) |
| `KEYCLOAK_PUBLIC_BASE_URL` | `https://<global.domain>/keycloak` (expected token issuer) |
| `GMAIL_FROM_ADDRESS` / `GMAIL_APP_PASSWORD` | secret `egov-notification-mail` / `mailsenderusername`, `mailsenderpassword` |
| `SMSCOUNTRY_USERNAME` / `SMSCOUNTRY_PASSWORD` | secret `egov-notification-sms` / `username`, `password` |
| `HMAC_SECRET` | secret `hmac-secret` / `hmac-secret` (required; the same key the other core services use for blind-index hashes) |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/notify`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/notify)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/notify/values.yaml)
