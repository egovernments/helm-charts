# Excel ingestion

Excel ingestion generates and validates health campaign workbooks. The chart exposes
`/excel-ingestion` on port 8080 through the DIGIT gateway.

- Set `global.mode` to `dev` and set `image.tag` and `initContainers.dbMigration.image.tag`
  to matching builds that support DIGIT 3 workbook user validation. The chart's
  default image tag points to the existing legacy release.
- The migration init container owns the Excel ingestion tables in the `public` schema.
  It records migrations in `excel_ingestion_flyway_history`.
- The application uses the database and Kafka settings from `egov-config` and the
  credentials from the `db` Secret. Configure the HCM persister to load
  `local-setup/persister/excel-ingestion-persister.yml` from HCMNXT.
- The `egov-service-host` ConfigMap must provide `boundary`, `mdms-v2`, `filestore`,
  `localization`, `project-factory`, `facility`, `individual`, and `keycloak`.
  Include Keycloak's HTTP context path in its URL. Workbook username validation
  requires the caller to be able to search users in the tenant's realm.
