# service-request

This chart deploys the HCM checklist API on DIGIT 3. It exposes `/service-request` through the shared gateway.

The `service-request-db` init container runs Flyway in the `public` schema. The app reads from the shared HCM database and publishes writes to Kafka. The HCM persister must load `backend/service-request/src/main/resources/service-request-persister.yml` from HCMNXT.

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret.

Set these values under `service-request` in the environment file when you need an override:

| Value | Setting |
|---|---|
| `ingress.context` | Gateway and application context. Both use `service-request` by default. |
| `java-tool-options` | JVM options. |
| `http-propagation-enabled` | Outbound HTTP context propagation. The service disables it by default. |
| `initContainers.dbMigration.schemaName` | Flyway migration schema. The default is `public`. |

Kargo writes the chart version and the app and migration image tags during promotion.

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-service-request` and `hcmnxt-service-request-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
