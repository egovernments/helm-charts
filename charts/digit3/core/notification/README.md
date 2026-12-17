# notification

Notification templates with email (SMTP) and SMS delivery.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `notification` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install notification digit3-core/notification -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
notification:
  kafka-consumer-group: "notification-service"
  tracing-export-enabled: "true"
```

Shared infrastructure endpoints (database, Kafka, OpenTelemetry) and the email/SMS credentials are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (topics, consumer groups, template/filestore paths) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `notification` |
| `httpPort` | Container + service port (`HTTP_PORT`) | `8080` (from common) |
| `initContainers.dbMigration.schemaTable` | Flyway history table (`SCHEMA_TABLE` / `MIGRATION_SCHEMA_TABLE`) | `notification_schema` |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `notification` |
| `context-path` | `SERVER_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/notification` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `SCHEMA_SEPARATION_MODE` | Schema per tenant (consume tenant-migration events); `false` serves every tenant from `public` | `true` |
| `schema-separation-topic` | `SCHEMA_SEPARATION_TOPIC` | Migration topic | `account-migration` |

### Migrations (init container)

| Key | Env var | Description | Default |
|---|---|---|---|
| `migration-locations` | `MIGRATION_FLYWAY_LOCATIONS` | App-level migration scripts | `classpath:db/migration` |

### External services

| Key | Env var | Description | Default |
|---|---|---|---|
| `template-config-path` | `TEMPLATE_CONFIG_PATH` | Template-config render path | `template-config/v3/render` |
| `filestore-path` | `FILESTORE_PATH` | Filestore files path | `filestore/v3/files` |

### Email / SMS

Email (SMTP) and SMS provider hosts and credentials are platform-sourced (see below).

### Kafka

Brokers come from `SPRING_KAFKA_BOOTSTRAP_SERVERS`, injected by the common chart.

| Key | Env var | Description | Default |
|---|---|---|---|
| `kafka-consumer-group` | `KAFKA_CONSUMER_GROUP` | Consumer group | `notification-service` |

### PubSub topics

| Key | Env var | Default |
|---|---|---|
| `pubsub-type` | `PUBSUB_TYPE` | `kafka` |
| `topic-create-template` | `PUBSUB_TOPIC_CREATE_TEMPLATE` | `notification-create-template` |
| `topic-update-template` | `PUBSUB_TOPIC_UPDATE_TEMPLATE` | `notification-update-template` |
| `topic-delete-template` | `PUBSUB_TOPIC_DELETE_TEMPLATE` | `notification-delete-template` |
| `topic-send-email` | `PUBSUB_TOPIC_SEND_EMAIL` | `notification-send-email` |
| `topic-send-sms` | `PUBSUB_TOPIC_SEND_SMS` | `notification-send-sms` |
| `topic-email` | `PUBSUB_TOPIC_CONSUME_EMAIL` | `notification-email` |
| `topic-sms` | `PUBSUB_TOPIC_CONSUME_SMS` | `notification-sms` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `otel-service-name` | `OTEL_SERVICE_NAME` | `notification` |
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` (common chart) |
| `TEMPLATE_CONFIG_HOST` | `egov-service-host` / `template-config` |
| `FILESTORE_HOST` | `egov-service-host` / `filestore` |
| `SMTP_HOST` / `SMTP_PORT` | `egov-config` / `smtp-host`, `smtp-port` |
| `SMTP_FROM_NAME` | `egov-config` / `mail-sender-name` |
| `SMTP_USERNAME` / `SMTP_PASSWORD` / `SMTP_FROM_ADDRESS` | secret `egov-notification-mail` / `mailsenderusername`, `mailsenderpassword` |
| `SMS_PROVIDER_URL` | `egov-config` / `sms-provider-url` |
| `SMS_PROVIDER_USERNAME` / `SMS_PROVIDER_PASSWORD` | secret `egov-notification-sms` / `username`, `password` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/notification`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/notification)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/notification/values.yaml)
