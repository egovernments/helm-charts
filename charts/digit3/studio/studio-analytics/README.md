# studio-analytics

Reporting schema for DIGIT Studio. For each tenant it creates `<TENANT>_ANALYTICS` with views that BI tools (Superset, Power BI) read instead of the transactional tables, and it serves the API that marks form fields as safe for reports.

| | |
|---|---|
| **Project / Module** | `digit3` / `studio` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `studio-analytics` (no `-db` image: the service migrates each tenant's analytics schema itself) |

## Install

```bash
helm repo add digit3-studio https://helm.digit.org/digit3/studio
helm repo update
helm install studio-analytics digit3-studio/studio-analytics -n studio -f values.yaml
```

## Before installing

1. **Database login.** Create the service's own login once per environment, with `CREATE` on Studio's database:

   ```sql
   CREATE ROLE studio_analytics LOGIN PASSWORD '...';
   GRANT CREATE ON DATABASE <database> TO studio_analytics;
   ```

   It needs nothing else. `public-service-init` grants it read access to the Studio tables it needs, tenant by tenant.
2. **Secret.** Add `studio-analytics-db` with keys `username` and `password` to the target namespace, through `cluster-configs`.
3. **`public-service-init`.** Its shared database user needs `CREATEROLE`, to create each tenant's BI role. Set its `STUDIO_ANALYTICS_HOST` to this service to turn analytics on.

## Routing

Only `/studio-analytics/v1/` is public, behind the full auth stack. `/studio-analytics/internal/...` is called in-cluster by `public-service-init` and has no authentication of its own, so `ingress.context` must never be shortened to `studio-analytics`.

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
studio-analytics:
  db-sslmode: "disable"
```

`appType` is left unset on purpose. `java` would inject the Spring datasource with the shared database user's password, and this service must hold only its own login's.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods (one is enough: builds are short and run one at a time per service) | `1` |
| `image.repository` | Backend image name | `studio-analytics` |
| `httpPort` | Container + service port (`SERVER_PORT`) | `8080` |
| `heap` | JVM heap flags (`JAVA_OPTS`) | `-XX:MaxRAMPercentage=75` |
| `ingress.context` | Public route; see Routing | `studio-analytics/v1/` |
| `securityContext.runAsUser` | Unprivileged user the image is built for | `10001` |
| `cpu_requests` / `memory_requests` | Requests | `100m` / `256Mi` |
| `cpu_limits` / `memory_limits` | Limits (the CPU limit sets the startup time) | `1000m` / `512Mi` |
| `healthChecks.livenessProbe` / `.readinessProbe` | Probes on `/health/liveness` and `/health/readiness` | enabled |
| `tracing-enabled` | Inject OpenTelemetry env (via common) | `false` |

### Application

| Key | Env var | Description | Default |
|---|---|---|---|
| `db-sslmode` | `DB_SSLMODE` | TLS mode of the database connection | `require` |
| `db-max-pool-size` | `DB_MAX_POOL_SIZE` | Database connections per pod | `5` |
| `review-roles` | `STUDIO_ANALYTICS_REVIEW_ROLES` | Roles allowed to review fields, comma-separated | `STUDIO_ADMIN,STUDIO_DESIGNER` |

## Sourced from the platform (not set in this chart)

Read from `cluster-configs` resources, which must exist in the target namespace.

| Env var | Source |
|---|---|
| `DB_HOST` / `DB_PORT` / `DB_NAME` | `egov-config` / `db-host`, `db-port`, `db-name` |
| `DB_USER` / `DB_PASSWORD` | secret `studio-analytics-db` / `username`, `password` |

## Source

- Chart: [`charts/digit3/studio/studio-analytics`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/studio/studio-analytics)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/studio/studio-analytics/values.yaml)
