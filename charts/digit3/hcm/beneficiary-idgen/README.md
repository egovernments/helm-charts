# beneficiary-idgen

This chart deploys the HCM ID pool at `/beneficiary-idgen`. DIGIT 3 IdGen generates the IDs. The HCM service allocates them to field devices and tracks their use.

The `beneficiary-idgen-db` init container creates the pool and dispatch log tables. The HCM persister must load both mappings from `backend/beneficiary-idgen/src/main/resources/config/` in HCMNXT:

- `id-pool-persister.yml`
- `id-pool-dispatch-log-persister.yml`

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret. Set overrides under `beneficiary-idgen` in the environment file.

| Value | Setting |
|---|---|
| `ingress.context` | Gateway and application context. The default is `beneficiary-idgen`. |
| `idgen.hostKey` | Key for DIGIT 3 IdGen in `egov-service-host`. The default is `idgen`. |
| `idgen.templateCode` | IdGen template code. Register `id.pool.number` for each tenant that generates pool IDs. |
| `redis.hostKey`, `redis.portKey` | Keys for Redis in `egov-config`. |
| `redis.keyPrefix` | Prefix for dispatch counters when deployments share Redis. |
| `initContainers.dbMigration.schemaName` | Flyway schema. The default is `public`. |
| `extraEnv.app` | Additional application settings. |

Kargo sets the chart version and both image tags during promotion.

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-beneficiary-idgen` and `hcmnxt-beneficiary-idgen-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
