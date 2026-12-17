# household

This chart deploys the DIGIT 3 HCM Household API at `/household`. The `household-db` init container runs the database migrations. The HCM persister must load `backend/household/src/main/resources/household-persister.yml` from HCMNXT.

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret. The app also reads Redis settings from `egov-config`.

Set overrides under `household` in the environment file. Use `serviceHostKeys` to select entries from `egov-service-host`. Use `cache-key-prefix` to isolate the app's Redis keys and `extraEnv.app` for other app settings.

Kargo sets the chart version and both image tags during promotion.
