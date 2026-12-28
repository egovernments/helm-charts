# Health Notification Service

This service consumes HCM events from Kafka. The chart keeps HTTP endpoints inside the cluster.
The Flyway init container creates `scheduled_notification` in `public`.

Before the first HCMNXT promotion:

1. Map `serviceHostKeys` to the service URLs in `egov-service-host`, including `VAULT_URI`.
2. Set `STATE_LEVEL_TENANT_ID` in `extraEnv.app`.
3. Create the `vault-approle` Secret in the service namespace with keys `role-id` and `secret-id`.
4. Grant that AppRole permission to encrypt and decrypt with the `health-notification` Transit key.
5. Configure the HCM persister with `local-setup/persister/health-notification-persister.yml`.

For `global.mode: dev`, set `useHcmnxtImages: true`. Kargo must supply the same `develop-<commit>` tag
for `image.tag` and `initContainers.dbMigration.image.tag`. The chart then selects
`hcmnxt-health-notification-service` and `hcmnxt-health-notification-service-db`.
