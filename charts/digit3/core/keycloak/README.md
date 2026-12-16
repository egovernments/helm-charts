# keycloak

Keycloak for DIGIT 3.0 (custom citizen-registration SPI build). Identity and access management: issues tokens, registers citizens via OTP and assigns their role through the custom SPI listener.

| | |
|---|---|
| **Project / Module** | `digit3` / `core` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `keycloak` (tag `master-625411a`) |

## Install

```bash
helm repo add digit3-core https://helm.digit.org/digit3/core
helm repo update
helm install keycloak digit3-core/keycloak -n digit3-core -f values.yaml
```

## How configuration works

Every parameter below is overridable. Values resolve from lowest to highest priority:

1. **common chart defaults** - shared platform defaults (lowest).
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named after the chart in `environments/<env>.yaml` (highest).

```yaml
# environments/<env>.yaml  -- overrides win over the chart defaults
keycloak:
  image:
    tag: "master-625411a"   # Kargo (digit-core3-0) writes this
  hostname-strict: "true"
  otp-host: "http://otp:8080/"
```

Shared infrastructure endpoints (database URL) are **not** set here - they come from the `egov-config` ConfigMap and secrets (`kc-db`, `kc-admin`, `db`) managed by the `cluster-configs` chart. App-specific settings (OTP paths, features, metrics) live in this chart and are overridable per environment.

Before Keycloak starts, a `db-init` init container reads the JDBC URL from `egov-config/<dbInit.urlKey>`, waits for the server and, as the admin user, creates the `kc-db` role and the database owned by it. It is idempotent on every start.

## Parameters

### Deployment

| Key | Description | Default |
|---|---|---|
| `replicas` | Number of pods | `1` |
| `image.repository` | Backend image name | `keycloak` |
| `image.tag` | Image tag (written per env by Kargo) | `master-625411a` |
| `httpPort` | Container + service port | `8080` (from common) |
| `namespace` | Target namespace (`global.namespace` in the env file wins) | `digit3-core` |
| `cpu_requests` / `memory_requests` | Resource requests | `250m` / `512Mi` |
| `cpu_limits` / `memory_limits` | Resource limits | `500m` / `1024Mi` |
| `serviceMonitor.enabled` | Create a Prometheus ServiceMonitor | `false` |

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.enabled` | - | Create the ingress | `true` |
| `ingress.gateway` | - | Route through the gateway | `false` |
| `ingress.context` | - | Route segment | `keycloak` |
| `kc-http-relative-path` | `KC_HTTP_RELATIVE_PATH` | Keycloak HTTP relative path | `/keycloak` |
| `kc-proxy-headers` | `KC_PROXY_HEADERS` | Proxy headers Keycloak trusts (`xforwarded` or `forwarded`). `KC_HTTP_ENABLED` is fixed at `true`: TLS ends at the ingress / Kong | `xforwarded` |
| `hostname-strict` | `KC_HOSTNAME_STRICT` | Strict hostname resolution | `true` |

`KC_HOSTNAME` is derived as `https://<global.domain>/keycloak` so issuer and redirect URLs are correct behind the ingress.

### Server / features

| Key | Env var | Description | Default |
|---|---|---|---|
| `kc-features` | `KC_FEATURES` | Enabled Keycloak features | `token-exchange,admin-fine-grained-authz` |

### Database

| Key | Env var | Description | Default |
|---|---|---|---|
| `kc-db` | `KC_DB` | Database vendor | `postgres` |

### Events

| Key | Env var | Description | Default |
|---|---|---|---|
| `register-citizen-listener-enabled` | `KC_SPI_EVENTS_LISTENER_REGISTER_CITIZEN_LISTENER_ENABLED` | Enable the citizen-registration listener | `true` |

### Metrics

| Key | Env var | Description | Default |
|---|---|---|---|
| `metrics-enabled` | `KC_METRICS_ENABLED` | Enable metrics (management stays on default port 9000). Use a real boolean in the env file: a non-empty string `"false"` is truthy in Helm | `true` |

### OTP / citizen registration

`otp-default` sets a fixed code that always logs in (browser and direct grant) and completes registration. Leave it empty, the default, except in test environments.

| Key | Env var | Description | Default |
|---|---|---|---|
| `otp-host` | `OTP_HOST` | OTP service base URL | `http://otp:8080/` |
| `otp-generate-path` | `OTP_GENERATE_PATH` | Generate path | `otp/v3/generate` |
| `otp-resend-path` | `OTP_RESEND_PATH` | Resend path | `otp/v3/resend` |
| `otp-verify-path` | `OTP_VERIFY_PATH` | Verify path | `otp/v3/verify` |
| `otp-invalidate-path` | `OTP_INVALIDATE_PATH` | Invalidate path | `otp/v3/invalidate` |
| `otp-email-purpose` | `OTP_EMAIL_PURPOSE` | Email OTP purpose | `login` |
| `otp-sms-purpose` | `OTP_SMS_PURPOSE` | SMS OTP purpose | `login` |
| `otp-registration-purpose` | `OTP_REGISTRATION_PURPOSE` | Registration OTP purpose | `registration` |
| `otp-default` | `OTP_EMAIL_DEFAULT_OTP` / `OTP_SMS_DEFAULT_OTP` / `OTP_REGISTRATION_DEFAULT_OTP` | Fixed OTP, test environments only; empty renders no `*_DEFAULT_OTP` | `""` (off) |
| `otp-registration-roles` | `OTP_REGISTRATION_ROLES` | Roles granted on self-registration | `CITIZEN` |
| `email-destination-attribute` | `KEYCLOAK_EMAIL_DESTINATION_ATTRIBUTE` | User attribute holding email | `email` |
| `sms-destination-attribute` | `KEYCLOAK_SMS_DESTINATION_ATTRIBUTE` | User attribute holding mobile | `mobileNumber` |
| `http-client-connect-timeout-ms` | `HTTP_CLIENT_CONNECT_TIMEOUT_MS` | OTP client connect timeout | `3000` |
| `http-client-request-timeout-ms` | `HTTP_CLIENT_REQUEST_TIMEOUT_MS` | OTP client request timeout | `5000` |

### Database bootstrap (db-init)

| Key | Description | Default |
|---|---|---|
| `dbInit.enabled` | Run the db-init init container | `true` |
| `dbInit.urlKey` | `egov-config` key holding the JDBC URL | `keycloak-db-url` |
| `dbInit.image` | psql image (>= 15 for `\getenv`) | `postgres:17-alpine` |
| `dbInit.adminUser` | Admin role (needs CREATEROLE + CREATEDB) | `postgres` |
| `dbInit.adminSecret.name` / `.key` | Secret holding the admin password | `db` / `superuserPassword` |

## Sourced from the platform (not set in this chart)

These are injected from `cluster-configs` resources and must exist in the target namespace.

| Env var | Source |
|---|---|
| `KC_DB_URL` | `egov-config` / `keycloak-db-url` (`dbInit.urlKey`) |
| `KC_DB_USERNAME` / `KC_DB_PASSWORD` | secret `kc-db` |
| `KEYCLOAK_ADMIN` / `KEYCLOAK_ADMIN_PASSWORD` | secret `kc-admin` |
| `PGPASSWORD` (db-init admin) | secret `db` / `superuserPassword` |

## Source

- Chart: [`charts/digit3/core/keycloak`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/core/keycloak)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/core/keycloak/values.yaml)
