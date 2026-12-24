# household

This chart deploys the DIGIT 3 HCM Household API at `/household`. The `household-db` init container runs the database migrations. The HCM persister must load `backend/household/src/main/resources/household-persister.yml` from HCMNXT.

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret. The app also reads Redis settings from `egov-config`.

Set overrides under `household` in the environment file. Use `serviceHostKeys` to select entries from `egov-service-host`. Use `cache-key-prefix` to isolate the app's Redis keys and `extraEnv.app` for other app settings.

Kargo sets the chart version and both image tags during promotion.

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-household` and `hcmnxt-household-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
