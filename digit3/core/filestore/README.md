# filestore

File upload, storage and retrieval for DIGIT 3.0. Stores objects in an S3-compatible backend (AWS S3 or in-cluster SeaweedFS, the `digit3/backbone/seaweedfs` chart) or in Azure Blob Storage, and records metadata in PostgreSQL.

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

`s3-source` chooses the backend: `s3` (this section) or `azure` ([Azure Blob Storage](#azure-blob-storage) below). With `azure`, none of the `s3-*` / `minio-*` keys and no `minio` secret are used.

Access credentials come from the `minio` secret (`accesskey` / `secretkey`) as `S3_ACCESS_KEY` / `S3_SECRET_KEY`. The name is kept from MinIO; the SeaweedFS chart reads the same Secret (`auth.existingSecret: minio`).

| Key | Env var | Description | Default |
|---|---|---|---|
| `s3-bucket` | `S3_BUCKET` | Write bucket | `digit-filestore-bucket` |
| `s3-read-bucket` | `S3_READ_BUCKET` | Read bucket; falls back to `s3-bucket` when unset | `(s3-bucket)` |
| `s3-region` | `S3_REGION` | Bucket region | `us-east-1` |
| `s3-endpoint` | `S3_ENDPOINT` | Object-store endpoint: the in-cluster SeaweedFS by default (any cloud); see Clouds below | `seaweedfs.backbone:8333` |
| `s3-source` | `S3_SOURCE` | Storage backend: `s3` or `azure` (case-insensitive) | `s3` |
| `file-url-expiry-seconds` | `FILE_URL_EXPIRY_SECONDS` | How long download and upload URLs stay valid, in seconds, on S3 and Azure. At most `604800` (7 days) on S3 | `3600` |
| `s3-use-ssl` | `S3_USE_SSL` | TLS to the S3 endpoint (`true` for AWS S3 / GCS) | `false` |
| `minio-use-ssl` | `MINIO_USE_SSL` | TLS to an in-cluster S3 endpoint (name kept from MinIO) | `false` |

#### Clouds

filestore speaks the S3 API, so the store is chosen by the endpoint alone:

| Where | `s3-endpoint` | `s3-region` | `s3-use-ssl` | Keys in the `minio` Secret |
|---|---|---|---|---|
| Any cloud / on-prem (default) | `seaweedfs.backbone:8333` (digit3/backbone/seaweedfs) | `us-east-1` | `false` | the SeaweedFS identity |
| AWS | `s3.<region>.amazonaws.com` | `<region>` | `true` | IAM access key |
| GCP | `storage.googleapis.com` (GCS XML API) | `auto` | `true` | GCS HMAC key (not tested yet) |
| Azure | Blob Storage has no S3 API: keep SeaweedFS, or set `s3-source: "azure"` (see [Azure Blob Storage](#azure-blob-storage)) | | | |

### Azure Blob Storage

Set `s3-source: "azure"`. Needs a filestore image that includes [digitnxt/digit3#1341](https://github.com/digitnxt/digit3/issues/1341);
an older image reads `azure` as local disk.

| Key | Env var | Description | Default |
|---|---|---|---|
| `azure-storage-account-name` | `AZURE_STORAGE_ACCOUNT_NAME` | Storage account. Required with `azure` (rendering fails without it) | `""` |
| `azure-storage-container` | `AZURE_STORAGE_CONTAINER` | Write container. Required with `azure` | `""` |
| `azure-storage-read-container` | `AZURE_STORAGE_READ_CONTAINER` | Read container; blank = the write container | `""` |
| `azure-storage-endpoint` | `AZURE_STORAGE_ENDPOINT` | Blob endpoint, for sovereign clouds or private endpoints; blank = `https://<account>.blob.core.windows.net` | `""` |
| `azure-storage-secret-name` | `AZURE_STORAGE_ACCOUNT_KEY` | Secret holding the account key under the key `account-key` | `filestore-azure` |

Before installing:

1. **Create the container yourself, private** (no public access). filestore never creates containers, and it serves
   files through time-limited SAS URLs.
2. **Create the key Secret** in filestore's namespace. Don't put the key in a values file:
   ```bash
   kubectl -n <namespace> create secret generic filestore-azure \
     --from-literal=account-key="$AZURE_STORAGE_ACCOUNT_KEY"
   ```
   Or, if you manage secrets through `cluster-configs`, add a `filestore-azure` entry with an `account-key` value there.
3. **Prefer a storage account used only by filestore.** The account key opens every container in the account.
   To rotate it, switch the Secret to the second key, restart filestore, then regenerate the first.

```yaml
# environments/<env>.yaml
filestore:
  s3-source: "azure"
  azure-storage-account-name: "acmeprodfiles"
  azure-storage-container: "filestore"
```

Notes:

- Browser uploads to the URL from `POST /v3/files/upload-url` must send the header `x-ms-blob-type: BlockBlob`, and the
  storage account needs a CORS rule for the UI's origin.
- Files from DIGIT 2.9 (`filesource = AzureBlobStorage`, file name `<container>/<path>`) are readable when `<container>`
  is the write or read container.
- Switching an existing install from S3 to Azure doesn't move its files: files on the old store stop being served.
- The service doesn't contact Azure at startup, so a wrong key or a missing container shows up on the first upload or
  download. More: [filestore deploy guide](https://github.com/digitnxt/digit3/blob/master/docs/deploy/configure/filestore.md#azure-blob-storage).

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
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | secret `minio` (only with `s3-source: "s3"`) |
| `AZURE_STORAGE_ACCOUNT_KEY` | secret `filestore-azure` / `account-key` (only with `s3-source: "azure"`; you create it) |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/filestore`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/filestore)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/filestore/values.yaml)
