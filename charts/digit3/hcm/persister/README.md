# persister

Generic Kafka-to-PostgreSQL persister for HCM. It consumes the topics named in its persister
YAML configs (for example `save-product-topic` in `product-persister.yml`) and writes each
record to the database. Ported from the 2.x persister chart (DIGIT-DevOps, `unified-dev`);
DIGIT 3.0 Core no longer ships a persister, so HCM 3.0 runs its own.

| | |
|---|---|
| **Project / Module** | `digit3` / `hcm` |
| **Chart type** | application |
| **Depends on** | `common` (library chart) |
| **Backend image** | `persister` (no `-db` image: the persister owns no tables) |
| **Context path** | `/persister` (`ingress.context`, passed to the app as `SERVER_SERVLET_CONTEXT_PATH`; the probes use it) |

## Install

```bash
helm repo add digit3-hcm https://helm.digit.org/digit3/hcm
helm repo update
helm install persister digit3-hcm/persister -n hcm-3-0 -f values.yaml
```

## How configuration works

Every parameter is overridable. Values resolve lowest to highest priority:

1. **common chart defaults** - shared platform defaults.
2. **this chart's `values.yaml`** - the service defaults below.
3. **the environment file** - a `persister` block in the environment values file (wins).

`appType: java`, so the datasource (`db-url` from `egov-config`, user/password from the `db`
Secret), Hikari pool, Kafka bootstrap (`kafka-brokers` from `egov-config`), timezone and Tomcat
tuning are injected by `common`. Point those at the target database and Kafka in the
environment's `egov-config` / `db`; do not redefine them here. The image tag is the chart
`appVersion` in `prod` mode.

Nothing environment-specific is defaulted: **`persist-yml-path` is required** and the chart
fails to render without it.

## Persister configs

`persist-yml-path` is a comma-separated list. Each entry is a `file://` path, an `https://` URL,
or a folder (every `.yml`/`.yaml` inside is loaded).

To load configs from a (private) git repo, enable `configSync`. A git-sync v4 init container
clones the repo before the persister starts, at `/work-dir/<configSync.link>/`:

```yaml
persister:
  configSync:
    enabled: true
    repo: "git@github.com:<org>/<repo>.git"
    ref: "develop"
    link: "configs"
  persist-yml-path: "file:///work-dir/configs/backend/product/src/main/resources/product-persister.yml,file:///work-dir/configs/backend/facility/src/main/resources/facility-persister.yml"
```

The SSH key comes from the Secret `configSync.sshSecret` (default `git-creds`), keys `ssh`
(private key) and `known_hosts`. The persister reads the configs only at startup, so restart the
pod after a config change.

## Parameters

| Key | Env var | Default |
|---|---|---|
| `persist-yml-path` | `EGOV_PERSIST_YML_REPO_PATH` (the app's property name, fixed in the jar) | **required** |
| `configSync.enabled` / `repo` / `ref` / `link` | git-sync init container | `false` / - / - / `configs` |
| `configSync.sshSecret` | SSH key Secret | `git-creds` |
| `configSync.image` | git-sync image | `registry.k8s.io/git-sync/git-sync:v4.4.0` |
| `bulk-enabled` | `PERSISTER_BULK_ENABLED` | `false` |
| `batch-topics` | `PERSISTER_BATCH_TOPICS` | `""` |
| `kafka-consumer-group-id` | `SPRING_KAFKA_CONSUMER_GROUP_ID` | `infra-persist` |
| `ingress.context` | `SERVER_SERVLET_CONTEXT_PATH` (`/<context>`) | `persister` |
| `kafka-producer-acks` | `SPRING_KAFKA_PRODUCER_ACKS` | `all` |
| `kafka-producer-idempotence` | `SPRING_KAFKA_PRODUCER_PROPERTIES_ENABLE_IDEMPOTENCE` | `true` |
| `dead-letter-max-retries` | `PERSISTER_DEAD_LETTER_MAX_RETRIES` | `5` |
| `db-health-check-interval-ms` | `PERSISTER_DB_HEALTH_CHECK_INTERVAL_MS` | `5000` |
| `heap` | `JAVA_OPTS` | `-Xmx768m -Xms512m` |
| `java-args` | `JAVA_ARGS` | `""` |
| `cpu_requests` / `cpu_limits` | resources | `100m` / `500m` |
| `memory_requests` / `memory_limits` | resources | `512Mi` / `1Gi` |
| datasource, Kafka bootstrap | from `egov-config` / `db` | (shared) |

## Differences from the 2.x persister chart

- Chart, release, image (`egovio/persister`) and context path (`/persister`, was `/common-persist`) are all
  named `persister`; the Kafka consumer group is `infra-persist` (was `egov-infra-persist`).
- The 2.x config list (`egovernments/configs`) and the 2.x HCM batch topics are no longer
  defaults; set both per environment.
- `JAEGER_SAMPLER_PARAM` dropped: tracing is OpenTelemetry via `common` (`tracing-enabled`).
- git-sync is a chart-owned init container (`configSync`) instead of common's
  `initContainers.gitSync`, whose image tag is replaced by the chart `appVersion` in prod mode.

## Verify in the environment

- `appVersion` `master-3b238aa` is the newest `master-<commit>` image on Docker Hub
  (2025-07). It predates the Java4Shell (CVE-2026-114938) runtime fix; until a patched master
  build exists, run a patched image with `global.mode: dev` + `image.tag`.
- Check the pod log lists every config file at startup, then post a record (e.g. product create)
  and confirm the row lands in the database.
