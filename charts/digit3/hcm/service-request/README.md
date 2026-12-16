# service-request

This chart deploys the HCM checklist API on DIGIT 3. It exposes `/service-request` through the shared gateway.

The `service-request-db` init container runs Flyway in the `public` schema. The app reads from the shared HCM database and publishes writes to Kafka. The HCM persister must load `backend/service-request/src/main/resources/service-request-persister.yml` from HCMNXT.

The `common` chart supplies database and Kafka settings from `egov-config` and database credentials from the `db` secret.
