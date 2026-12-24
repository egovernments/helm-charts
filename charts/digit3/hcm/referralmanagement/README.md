# referralmanagement

This chart deploys the DIGIT 3 HCM Referral Management API at `/referralmanagement`. The `referralmanagement-db` init container runs the migrations. The HCM persister must load `backend/referralmanagement/src/main/resources/referral-management-persister.yml` from HCMNXT.

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret. The app also reads Redis settings from `egov-config`.

Set overrides under `referralmanagement` in the environment file. Use `serviceHostKeys` to select entries from `egov-service-host`. Use `cache-key-prefix` to isolate the app's Redis keys and `extraEnv.app` for other app settings.

The default configuration disables pre-generated downloads and excludes Service Request from downloads. Verify the Individual API and configure encryption and object storage before enabling pre-generated downloads.

Kargo sets the chart version and both image tags during promotion.

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-referralmanagement` and `hcmnxt-referralmanagement-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
