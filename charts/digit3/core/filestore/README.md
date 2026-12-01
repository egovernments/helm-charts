# filestore

File upload, storage and retrieval for DIGIT 3.0. Stores objects in an S3-compatible backend (AWS S3 or in-cluster SeaweedFS, the `digit3/backbone/seaweedfs` chart) and records metadata in PostgreSQL.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `filestore` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install filestore digit3-core/filestore -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
filestore:
  s3-bucket: "acme-prod-files"
  s3-region: "eu-west-1"
  s3-endpoint: "s3.eu-west-1.amazonaws.com"   # AWS S3 instead of the in-cluster SeaweedFS
  s3-use-ssl: "true"
```

Shared infrastructure endpoints (database, Kafka, Redis, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (buckets, topics, consumer groups) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `filestore` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags | `-Xmx256m -Xms256m` |
| `persistence.enabled` | Mount a PVC (not needed with object storage) | `false` |
| `persistence.storageClassName` | StorageClass; `""` = the cluster's default class (any cloud) | `""` |
| `persistence.aws` / `azure` / `gce` / `openstack` / `iscsi` / `csi` | A pre-created disk (static PersistentVolume); set at most one | unset |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Gateway route segment | `filestore` |
| `context-path` | `SERVER_CONTEXT_PATH` | App servlet context path; blank derives `/<ingress.context>` so the app and gateway route stay in sync | `""` -> `/filestore` |

### Storage (S3: AWS S3 or SeaweedFS)

Access credentials come from the `minio` secret (`accesskey` / `secretkey`) as `S3_ACCESS_KEY` / `S3_SECRET_KEY`. The name is kept from MinIO; the SeaweedFS chart reads the same Secret (`auth.existingSecret: minio`).

| Key | Env var | Description | Default |
|---|---|---|---|
| `s3-bucket` | `S3_BUCKET` | Write bucket | `digit-filestore-bucket` |
| `s3-read-bucket` | `S3_READ_BUCKET` | Read bucket; falls back to `s3-bucket` when unset | `(s3-bucket)` |
| `s3-region` | `S3_REGION` | Bucket region | `us-east-1` |
| `s3-endpoint` | `S3_ENDPOINT` | Object-store endpoint: the in-cluster SeaweedFS by default (any cloud); see Clouds below | `seaweedfs.backbone:8333` |
| `s3-source` | `S3_SOURCE` | Storage driver | `s3` |
| `s3-use-ssl` | `S3_USE_SSL` | TLS to the S3 endpoint (`true` for AWS S3 / GCS) | `false` |
| `minio-use-ssl` | `MINIO_USE_SSL` | TLS to an in-cluster S3 endpoint (name kept from MinIO) | `false` |

#### Clouds

filestore speaks the S3 API, so the store is chosen by the endpoint alone:

| Where | `s3-endpoint` | `s3-region` | `s3-use-ssl` | Keys in the `minio` Secret |
|---|---|---|---|---|
| Any cloud / on-prem (default) | `seaweedfs.backbone:8333` (digit3/backbone/seaweedfs) | `us-east-1` | `false` | the SeaweedFS identity |
| AWS | `s3.<region>.amazonaws.com` | `<region>` | `true` | IAM access key |
| GCP | `storage.googleapis.com` (GCS XML API) | `auto` | `true` | GCS HMAC key (not tested yet) |
| Azure | Blob Storage has no S3 API: keep SeaweedFS | | | |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Consume tenant-migration events | `true` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL (`egov-service-host` / `account`) for tenant-migration's periodic reconcile, delete check and migrate-on-miss | from configmap |
| `schema-separation-mode` | `SCHEMA_SEPARATION_MODE` | Per-tenant schema isolation | `true` |
| `schema-separation-topic` | `SCHEMA_SEPARATION_TOPIC` | Migration topic | `account-migration` |

### Migrations (init container)

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` / `MIGRATION_SCHEMA_TABLE` | Flyway history table | `filestore_schema` |
| `initContainers.dbMigration.tenantMigrationOnInit` | `TENANT_MIGRATION_ON_INIT` (init) | Migrate every existing tenant's schema before the app starts (on every pod roll); the init container also gets `TENANT_MIGRATION_ENABLED` and `ACCOUNT_SERVICE_HOST` (`egov-service-host` key `account`) | `true` |
| `migration-locations` | `MIGRATION_FLYWAY_LOCATIONS` | App-level migration scripts | `classpath:db/migration` |

### Kafka

| Key | Env var | Description | Default |
|---|---|---|---|
| `kafka-auto-create-topics` | `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | Auto-create topics | `true` |
| `kafka-partitions` | `KAFKA_PARTITION_COUNT` | Default partitions | `1` |
| `kafka-replication-factor` | `KAFKA_REPLICATION_FACTOR` | Default replication | `1` |
| `kafka-consumer-group` | `KAFKA_CONSUMER_GROUP` | Consumer group | `filestore-service` |

### PubSub topics

| Key | Env var | Default |
|---|---|---|
| `pubsub-enabled` | `PUBSUB_ENABLED` | `true` |
| `pubsub-type` | `PUBSUB_TYPE` | `kafka` |
| `topic-upload-file` | `PUBSUB_TOPIC_UPLOAD_FILE` | `filestore-upload-file` |
| `topic-create-doc-category` | `PUBSUB_TOPIC_CREATE_DOC_CATEGORY` | `filestore-create-doc-category` |
| `topic-update-doc-category` | `PUBSUB_TOPIC_UPDATE_DOC_CATEGORY` | `filestore-update-doc-category` |
| `topic-delete-doc-category` | `PUBSUB_TOPIC_DELETE_DOC_CATEGORY` | `filestore-delete-doc-category` |

### Redis

| Key | Env var | Default |
|---|---|---|
| `redis-db` | `REDIS_DB` | `0` |
| `redis-consumer-group` | `REDIS_CONSUMER_GROUP` | `filestore-service` |
| `redis-consumer-id` | `REDIS_CONSUMER_ID` | `filestore-service-1` |
| `redis-retention-days` | `REDIS_RETENTION_DAYS` | `7` |
| `redis-max-stream-length` | `REDIS_MAX_STREAM_LENGTH` | `1000000` |
| `redis-cleanup-interval` | `REDIS_CLEANUP_INTERVAL` | `86400` |

### Observability

| Key | Env var | Default |
|---|---|---|
| `console-logs-enabled` | `CONSOLE_LOGS_ENABLED` | `true` |
| `otel-enabled` | `OTEL_ENABLED` | `true` |
| `otel-service-name` | `OTEL_SERVICE_NAME` | `filestore` |
| `otel-service-version` | `OTEL_SERVICE_VERSION` | `1.0.0` |
| `otel-metrics-enabled` | `OTEL_METRICS_ENABLED` | `true` |
| `otel-sampler-arg` | `OTEL_TRACES_SAMPLER_ARG` | `1.0` |
| `prometheus-port` | `PROMETHEUS_PORT` | `9090` |
| `tracing-export-enabled` | `MANAGEMENT_TRACING_EXPORT_ENABLED` | `false` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `KAFKA_BROKERS` | `egov-config` / `kafka-brokers` |
| `REDIS_ADDRESS` | `egov-config` / `redis-address` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `egov-config` / `otel-exporter-otlp-endpoint` |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | secret `minio` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/filestore`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/filestore)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/filestore/values.yaml)
