# inbox

Inbox (unified task list) for DIGIT 3.0 - Postgres-backed item store.

| | |
|---|---|
| **Project / Module** | `digit3` / `utilities` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `inbox` |

## What it is

The 3.0 inbox keeps a per-tenant table of inbox items. Modules publish their business
objects to Kafka (`inbox.item.topic`); the inbox consumes them into its Postgres store and
serves the unified task list. This replaces the 2.x model (elasticsearch + `egov-searcher`
+ per-module `service.search.mapping`), so none of that config is set here.

Source: DIGIT-Analytics, branch `feature/inbox-postgres-store`.

## Install

```bash
helm repo add digit3-utilities https://helm.digit.org/digit3/utilities
helm repo update
helm install inbox digit3-utilities/inbox -n digit3-utilities -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named `inbox` in `environments/<env>.yaml` (highest).

The datasource, Kafka brokers, pool and timezone come from `egov-config` / the `db` secret
via the `common` chart (`appType: java`) and are **not** set here. The item store reuses the
platform database (`egov-config/db-url`).

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `inbox` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-Xmx256m -Xms256m` |
| `tracing-enabled` | Inject OpenTelemetry env from common | `true` |

### Routing

| Key | Description | Default |
|---|---|---|
| `ingress.gateway` | Route through the API gateway | `true` |
| `ingress.context` | Gateway route segment (app context-path is hardcoded `/inbox`) | `inbox` |

### Item store

| Key | Env var | Description | Default |
|---|---|---|---|
| `inbox-platform` | `INBOX_PLATFORM` | Platform mode | `3.0` |
| `inbox-item-consumer-enabled` | `INBOX_ITEM_CONSUMER_ENABLED` | Consume the item topic into the store | `true` |
| `inbox-item-topic` | `INBOX_ITEM_TOPIC` | Kafka topic modules publish items to | `inbox-item-upsert` |
| `inbox-item-consumer-group` | `INBOX_ITEM_CONSUMER_GROUP` | Consumer group | `inbox-item` |
| `inbox-item-dead-letter-topic` | `INBOX_ITEM_DEAD_LETTER_TOPIC` | Dead-letter topic | `inbox-item-upsert-dlt` |
| `cache-expiry-minutes` | `CACHE_EXPIRY_MINUTES` | Cache TTL | `10` |

## Sourced from the platform (not set here)

| Env var | From |
|---|---|
| `SPRING_DATASOURCE_*` (store) + `INBOX_POSTGRES_STORE_URL` | `egov-config/db-url`, `db` secret |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config/kafka-brokers` |
| `APP_TIMEZONE`, pool, actuator base-path | `egov-config` (via common) |
| `OTEL_*` (when `tracing-enabled`) | `egov-config` |
