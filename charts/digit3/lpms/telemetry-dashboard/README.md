# telemetry-dashboard

Partner onboarding dashboard for LPMS: its pages and its API in one service. It reads the product
events the telemetry forwarder sends to PostHog and shows how each partner account is set up and
used. eGov users see every partner instance; a partner user sees only its own (Keycloak sign-in).
It is the only reader of PostHog and holds the PostHog read key. No database, no Kafka.

| | |
|---|---|
| **Project / Module** | `digit3` / `lpms` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `egovio/telemetry-dashboard` (built by the LnP repo, amd64 + arm64, non-root) |
| **Served at** | `https://<global.domain>/partner-dashboard/` |

## Install

```bash
helm repo add digit3-lpms https://helm.digit.org/digit3/lpms
helm repo update
helm install telemetry-dashboard digit3-lpms/telemetry-dashboard -n lpms -f values.yaml
```

The install stops and names the missing key if any setting without a default is left blank
(`posthog-project-id`, `keycloak-issuer-uri`, `keycloak-client-id`, the five figure settings and
`instances`).

## How configuration works

Every parameter below is overridable. Values resolve lowest to highest priority:

1. **common chart defaults** - shared platform defaults.
2. **this chart's `values.yaml`** - the service defaults listed below.
3. **the environment file** - a block named `telemetry-dashboard` in `environments/<env>.yaml` (wins).

```yaml
# environments/<env>.yaml
telemetry-dashboard:
  posthog-project-id: "<project id>"
  keycloak-issuer-uri: "https://<domain>/keycloak/realms/partner-dashboard"
  keycloak-client-id: "partner-dashboard"
  headline-environment: "uat"
```

Not routed through the kong gateway (`ingress.gateway: false`): the dashboard runs its own
Keycloak sign-in and checks the Bearer token on its API itself. `appType` is `""`, so `common`
injects no datasource, Kafka or actuator env: the service has none of these, and its health
endpoints stay at `/actuator/health/*`, the only paths open without sign-in.

## Parameters

### Routing

| Key | Env var | Description | Default |
|---|---|---|---|
| `ingress.context` | - | Route segment | `partner-dashboard` |
| `ingress.gateway` | - | Route via kong. The dashboard signs users in itself, so `false` | `false` |
| `context-path` | `DASHBOARD_CONTEXT_PATH` | Blank derives `/<ingress.context>` | `""` -> `/partner-dashboard` |
| `forward-headers` | `DASHBOARD_FORWARD_HEADERS` | Trust `X-Forwarded-*` from the ingress, for https sign-in redirects | `framework` |

### Deployment

| Key | Env var | Description | Default |
|---|---|---|---|
| `replicas` | - | Number of pods | `1` |
| `image.repository` | - | Image name; without `/` it is prefixed with `global.containerRegistry` (`egovio`), with `/` it is used as-is | `telemetry-dashboard` |
| `httpPort` | `DASHBOARD_PORT` | Container and service port | `8080` |
| `appType` | - | `""`: no shared java env (no database, no Kafka) | `""` |
| `healthChecks.livenessProbePath` / `readinessProbePath` | - | Probe path; common prepends the context -> `/partner-dashboard/actuator/health/liveness` and `/readiness` | `/actuator/health/liveness`, `/actuator/health/readiness` |
| `resources` | - | Requests / limits | `100m`/`384Mi` requested, `500m`/`768Mi` limit |

### PostHog

| Key | Env var | Description | Default |
|---|---|---|---|
| `posthog-host` | `POSTHOG_HOST` | PostHog address (the one the forwarder writes to) | `https://us.posthog.com` |
| `posthog-project-id` | `POSTHOG_PROJECT_ID` | PostHog project id | required |
| `posthog-concurrency` | `DASHBOARD_POSTHOG_CONCURRENCY` | PostHog queries run at once (PostHog Cloud allows 3 per project) | `3` |
| `query-wait-seconds` | `DASHBOARD_QUERY_WAIT_SECONDS` | How long one PostHog query may run before its card shows an error | `120` |
| `refresh-minutes` | `DASHBOARD_REFRESH_MINUTES` | How often a held answer is read again in the background | `15` |
| `live-refresh-minutes` | `DASHBOARD_LIVE_REFRESH_MINUTES` | The same for the minute-level health figures | `5` |
| `keep-warm-hours` | `DASHBOARD_KEEP_WARM_HOURS` | An answer nobody opened for this long stops being refreshed | `24` |
| `budget-floor-mb` | `DASHBOARD_BUDGET_FLOOR_MB` | Below this much of PostHog's hourly read budget left, background refreshes wait | `2000` |
| `warm-at-start` | `DASHBOARD_WARM_AT_START` | Read the default pages once at start | `true` |
| `posthog-requests-per-hour` | `DASHBOARD_POSTHOG_REQUESTS_PER_HOUR` | Requests the background refresh may send to PostHog's query API per hour (PostHog allows 2400) | `1800` |

The queries read three stored copies of the events that PostHog refreshes every 15 minutes. They are created once
per PostHog project with `services/telemetry/dashboard/posthog-views/create_views.py` in the LnP repository (see the
README there) before this chart is installed or upgraded to 0.2.0.

### Sign-in (Keycloak)

| Key | Env var | Description | Default |
|---|---|---|---|
| `keycloak-issuer-uri` | `KEYCLOAK_ISSUER_URI` | The realm's issuer address | required |
| `keycloak-client-id` | `KEYCLOAK_CLIENT_ID` | The dashboard's confidential client | required |
| `egov-role` | `DASHBOARD_EGOV_ROLE` | Realm role that sees every partner instance | `egov-viewer` |

### Figures

| Key | Env var | Description | Default |
|---|---|---|---|
| `stall-days` | `DASHBOARD_STALL_DAYS` | Days without progress before an account in set-up counts as stuck | required |
| `dormant-days` | `DASHBOARD_DORMANT_DAYS` | Days without applications before a live account counts as dormant (live = an application within this many days) | required |
| `target-business-days` | `DASHBOARD_TARGET_BUSINESS_DAYS` | Target business days for an account to go live | required |
| `freshness-window-minutes` | `DASHBOARD_FRESHNESS_WINDOW_MINUTES` | An instance counts as silent after this many minutes with no events | required |
| `freshness-target-minutes` | `DASHBOARD_FRESHNESS_TARGET_MINUTES` | Target for how fresh the data is | required |
| `excluded-accounts` | `DASHBOARD_EXCLUDED_ACCOUNTS` | Accounts left out of every figure (comma-separated) | `""` |
| `instances` | `DASHBOARD_INSTANCES` | Partner instances, `;`-separated, each `instance\|partner\|environment\|host` | required |
| `headline-environment` | `DASHBOARD_HEADLINE_ENVIRONMENT` | Where use counts when no environment is chosen: `production`, or `uat` on an install with only UAT instances | `production` |

### Secret

| Key | Env var | Description | Default |
|---|---|---|---|
| `secret-name` | - | Secret holding the two keys below | `telemetry-dashboard` |

## Sourced from the platform (not set in this chart)

| Env var | Source |
|---|---|
| `POSTHOG_PERSONAL_API_KEY` | Secret `<secret-name>`, key `posthog-personal-api-key` (a PostHog personal API key, "Query: Read" only, limited to the project) |
| `KEYCLOAK_CLIENT_SECRET` | Secret `<secret-name>`, key `keycloak-client-secret` (the client's secret from Keycloak) |

The Secret is rendered by `cluster-configs` from the environment's SOPS secrets file. Nothing else
is read from `egov-config`.

## Source

- Chart: [`charts/digit3/lpms/telemetry-dashboard`](https://github.com/egovernments/helm-charts/tree/master/charts/digit3/lpms/telemetry-dashboard)
- Full defaults: [`values.yaml`](https://github.com/egovernments/helm-charts/blob/master/charts/digit3/lpms/telemetry-dashboard/values.yaml)
