# calculator

Fee calculation service for DIGIT 3.0. Persists its data in PostgreSQL, uses Redis, and calls the billing service.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `calculator` |
| **Migration image** | `calculator-db` |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install calculator digit3-core/calculator -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
calculator:
  redis-host: "valkey.backbone.svc.cluster.local"
  cors-allowed-origins: "https://{{ .Values.global.domain }}/my-ui"
```

Shared infrastructure endpoints (database, Kafka) are **not** set here - they come from the `egov-config` ConfigMap and secrets managed by the `cluster-configs` chart. App-specific settings (Redis, CORS) live in this chart and are overridable per environment.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `calculator` |
| `appType` | Runtime type | `java` |
| `dbEnv` | Also inject the `DB_*` contract (`DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_PORT`, `DB_DATASOURCE_URL`) from common | `true` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` (from common) |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0` |
| `resources` | CPU / memory requests and limits | `100m` / `768Mi` requests, `300m` / `1500Mi` limits |

### Routing

The gateway route is `ingress.context`; `gateway/route-path` is added by the common Service template from it.

| Key | Description | Default |
|---|---|---|
| `ingress.enabled` | Create the ingress | `true` |
| `ingress.gateway` | Route through the Kong gateway | `true` |
| `ingress.context` | Gateway route segment | `calculator` |
| `service.additionalAnnotations` | Gateway-sync annotations; `gateway/route-auth: protected` puts the route behind the full auth stack | `gateway/route-auth: protected` |

### Health checks

| Key | Description | Default |
|---|---|---|
| `healthChecks.enabled` | Enable liveness and readiness probes | `true` |
| `healthChecks.livenessProbePath` | Liveness path, under `ingress.context` | `/health` |
| `healthChecks.readinessProbePath` | Readiness path, under `ingress.context` | `/health` |

### Redis

| Key | Env var | Description | Default |
|---|---|---|---|
| `redis-host` | `REDIS_HOST` | Redis host | `redis.backbone` |
| `redis-port` | `REDIS_PORT` | Redis port | `6379` |

### CORS

| Key | Env var | Description | Default |
|---|---|---|---|
| `cors-allowed-origins` | `CORS_ALLOWED_ORIGINS` | Comma-separated allowed origins; templated, so `{{ .Values.global.domain }}` resolves | `https://<global.domain>/license/citizen`, `/license/employee`, `/license/admin` |

### Datasource / migrations

Migration runs in an init container; app-boot Flyway is off (`SPRING_FLYWAY_ENABLED=false`, set by common).

| Key | Env var | Description | Default |
|---|---|---|---|
| `initContainers.dbMigration.enabled` | - | Run the Flyway migration init container | `true` |
| `initContainers.dbMigration.image.repository` | - | Migration image name | `calculator-db` |
| `initContainers.dbMigration.schemaTable` | `SCHEMA_TABLE` (init) | Flyway history table | `calculator_schema` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `CALCULATOR_BILLING_HOST` | `egov-service-host` / `billing` |
| `SPRING_DATASOURCE_URL` / `DB_DATASOURCE_URL` | `egov-config` / `db-url` |
| `SPRING_DATASOURCE_USERNAME` / `DB_USER` | secret `db` / `username` |
| `SPRING_DATASOURCE_PASSWORD` / `DB_PASSWORD` | secret `db` / `password` |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `egov-config` / `kafka-brokers` |
| `DB_URL` / `FLYWAY_LOCATIONS` | `egov-config` (init container) |
| `FLYWAY_USER` / `FLYWAY_PASSWORD` | secret `db` (init container) |

## Source

- Chart: [`charts/digit3/core/calculator`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/calculator)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/calculator/values.yaml)
