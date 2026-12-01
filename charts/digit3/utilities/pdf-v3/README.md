# pdf-v3

PDF generation service (v3, Playwright) for DIGIT 3.0.

| | |
|---|---|
| **Project / Module** | `digit3` / `utilities` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `pdf-v3` (+ `pdf-v3-db` migration image) |

## What it is

Renders PDFs from templates using a headless Playwright browser, pulling data from the
platform services and storing output in filestore. Ships a flyway migration init container
(`pdf-v3-db`) that owns the `pdf_v3_schema`.

## Install

```bash
helm repo add digit3-utilities https://helm.digit.org/digit3/utilities
helm repo update
helm install pdf-v3 digit3-utilities/pdf-v3 -n digit3-utilities -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named `pdf-v3` in `environments/<env>.yaml` (highest).

The datasource, Kafka brokers, pool and timezone come from `egov-config` / the `db` secret
via `common` (`appType: java`); Redis, filestore and localization come from `egov-config` /
`egov-service-host`. They are **not** set here.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `pdf-v3` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-Xmx1012m -Xms512m` |
| `initContainers.dbMigration.enabled` | Run the flyway migration init container | `true` |
| `initContainers.dbMigration.schemaTable` | Flyway schema-history table | `pdf_v3_schema` |

### Routing

| Key | Description | Default |
|---|---|---|
| `ingress.gateway` | Route through the API gateway | `true` |
| `ingress.context` | Gateway route segment / context-path | `pdf-v3` |
| `context-path` | `SERVER_CONTEXT_PATH` (blank derives `/<ingress.context>`) | `""` |

### App config

| Key | Env var | Description | Default |
|---|---|---|---|
| `jpa-ddl-auto` | `SPRING_JPA_HIBERNATE_DDL_AUTO` | Hibernate DDL mode | `update` |
| `kafka-consumer-group` | `SPRING_KAFKA_CONSUMER_GROUP_ID` | Consumer group | `pdf-service-group` |
| `kafka-auto-offset-reset` | `SPRING_KAFKA_CONSUMER_AUTO_OFFSET_RESET` | Offset reset | `earliest` |
| `redis-cache-ttl-minutes` | `REDIS_CACHE_TTL_MINUTES` | Cache TTL | `60` |
| `playwright-headless` | `PLAYWRIGHT_HEADLESS` | Headless browser | `true` |
| `playwright-page-width` | `PLAYWRIGHT_PAGE_WIDTH` | Page width | `8.27in` |
| `playwright-page-height` | `PLAYWRIGHT_PAGE_HEIGHT` | Page height | `11.69in` |
| `health-probe-tenant` | probe `X-Tenant-ID` header | Tenant for health probes | `default` |

## Sourced from the platform (not set here)

| Env var | From |
|---|---|
| `SPRING_DATASOURCE_*` | `egov-config/db-url`, `db` secret (via common) |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config/kafka-brokers` |
| `REDIS_HOST` / `REDIS_PORT` | `egov-config` |
| `EGOV_FILESTORE_HOST` | `egov-service-host/filestore` |
| `LOCALIZATION_SERVICE_HOST` | `egov-service-host/localization` |
