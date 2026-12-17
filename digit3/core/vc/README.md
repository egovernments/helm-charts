# vc

DIGIT 3.0 verifiable credentials service: issues, verifies, revokes, suspends and reinstates W3C verifiable credentials (VC Data Model 2.0, `jwt_vc_json`), with W3C Bitstring Status Lists for revocation and suspension. Signing is done by credential providers loaded from jars; the image ships the walt.id provider (keys in Vault transit).

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `vc` (+ `vc-db` migration init image) |

This is the core service from digit3 `src/services/vc`. It is not the `lpms/vc` chart, which runs license-certificate's build of the same image name (`v*` tags) under `/credential`; this chart runs digit3 `master-*` builds under `/vc`.

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install vc digit3-core/vc -n digit3-core -f values.yaml
```

## Prerequisites

- **A walt.id issuer-api** reachable at `waltid-issuer-url` (the `lpms/walt` chart runs one).
- **Vault transit** at `vault-transit-server` (URL including the mount), and an AppRole Secret (`vault-approle-secret`, keys `role-id` and `secret-id`) with transit rights. The service passes them to walt.id, which calls Vault. Without the Secret the pod still starts, but the walt.id provider doesn't register and issuing fails.
- **A public base URL** for status lists (`status-list-base-url`, or `https://<global.domain>`). It is signed into every credential, so it must not change once credentials are issued.

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
vc:
  waltid-issuer-url: "http://walt.my-namespace:7002"
  vault-transit-server: "http://vault.my-namespace:8200/v1/transit"
```

Shared infrastructure endpoints (database, Kafka, Redis, OpenTelemetry) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `vc` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0` |
| `resources` | Container requests/limits | requests `150m` / `512Mi`, limits `1` / `1Gi` |
| `healthChecks.enabled` | Liveness/readiness on `/vc/health` | `true` |

### Routing

| Key | Description | Default |
|---|---|---|
| `ingress.context` | Gateway route segment; must match the app's fixed context path `/vc` | `vc` |
| `service.additionalAnnotations` | `protected`, with one GET-only open path: `~/vc/status-lists/[^/]+/[^/]+$`, which verifiers fetch without a token | |

### Status lists

| Key | Env var | Description | Default |
|---|---|---|---|
| `status-list-base-url` | `VC_STATUS_LIST_BASE_URL` | Public base of the status-list URLs signed into credentials (`<base>/vc/status-lists/<tenantId>/<listId>`). Blank uses `https://<global.domain>`; with neither, issuing fails | `""` |

### Credential provider (walt.id)

| Key | Env var | Description | Default |
|---|---|---|---|
| `waltid-issuer-url` | `WALTID_ISSUER_URL` | walt.id issuer-api base URL | `http://walt:7002` |
| `vault-transit-server` | `VAULT_TRANSIT_SERVER` | Vault transit URL including the mount, passed to walt.id | `http://vault:8200/v1/transit` |
| `vault-approle-secret` | `VAULT_AUTH_ROLE_ID` / `VAULT_AUTH_SECRET_ID` | Secret with keys `role-id` and `secret-id` (optional: missing leaves the provider unregistered) | `vault-approle` |

### Localization

| Key | Env var | Description | Default |
|---|---|---|---|
| `localization-host` | `LOCALIZATION_HOST` | Localization base URL, **no trailing `/`** (the app appends `/localization/v3/messages`). Labels only; never fails a request | `http://localization:8080` |

### Kafka

| Key | Env var | Default |
|---|---|---|
| `topic-credential-create` | `VC_CREDENTIAL_CREATE_TOPIC` | `vc-credential-create` |
| `topic-credential-update` | `VC_CREDENTIAL_UPDATE_TOPIC` | `vc-credential-update` |
| `topic-issue-request` | `VC_ISSUE_REQUEST_TOPIC` | `digit.credential.issue.request` |
| `issue-consumer-group` | `VC_ISSUE_CONSUMER_GROUP` | `vc` |

### Tenant / schema separation

| Key | Env var | Description | Default |
|---|---|---|---|
| `tenant-migration-enabled` | `TENANT_MIGRATION_ENABLED` | Schema per tenant; `false` serves every tenant from `public` | `true` |
| `tenant-migration-consumer-group` | `TENANT_MIGRATION_CONSUMER_GROUP` | Migration consumer group | `vc` |
| `tenant-migration-delete-topic` | `TENANT_MIGRATION_DELETE_TOPIC` | Account's tenant-delete topic; the tenant's schema is dropped on delete | `account-delete-tenant` |
| `tenant-migration-delete-mode` | `DIGIT_TENANTMIGRATION_DELETE_MODE` | On tenant delete: `RENAME` (keep as `deleted_<epoch>_<code>`, drop after the grace period), `RETAIN` or `DROP` | `RENAME` |
| `tenant-migration-delete-grace-period` | `DIGIT_TENANTMIGRATION_DELETE_GRACEPERIOD` | How long a renamed schema is kept | `30d` |
| `tenant-migration-reconcile-interval` | `DIGIT_TENANTMIGRATION_RECONCILE_INTERVAL` | Periodic re-check of every tenant | `15m` |
| `tenant-migration-token-url`, `tenant-migration-client-id`, `tenant-migration-client-secret-name` | `ACCOUNT_TOKEN_URL`/`_CLIENT_ID`/`_CLIENT_SECRET` (init), `DIGIT_TENANTMIGRATION_ACCOUNT_TOKENURL`/`_CLIENTID`/`_CLIENTSECRET` (app) | Platform-realm client-credentials token for listing tenants; needed only with account's `platform-auth-enabled: "true"`. Secret key `client-secret`. Blank URL = no token | `""` |
| - | `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | Account's base URL for tenant-migration's reconcile, delete check and migrate-on-miss | `egov-service-host` / `account` |

### Migrations (init container)

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` / `TENANT_MIGRATION_SCHEMA_TABLE` | Flyway history table | `vc_schema` |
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
| `SPRING_DATA_REDIS_HOST` / `_PORT` | `egov-config` / `redis-host`, `redis-port` (health check only; vc keeps no cache) |
| `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` | `egov-config` / `otel-tracing-export-otlp-endpoint` |
| `DIGIT_TENANTMIGRATION_ACCOUNT_HOST` | `egov-service-host` / `account` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/vc`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/vc)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/vc/values.yaml)
