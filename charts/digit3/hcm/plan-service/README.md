# Plan Service

The chart serves `/plan-service` and runs Flyway before the application starts.

`useHcmnxtImages` defaults to `false`. Set it to `true` in `global.mode: dev` for HCMNXT builds.
Kargo must supply the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-plan-service` and `hcmnxt-plan-service-db`.
The switch leaves custom repositories and production images unchanged.

Set `employeeHostKey` to the Employee key in the `egov-service-host` ConfigMap for staff assignments.
An empty key adds no environment variable. An explicit `serviceHostKeys.DIGIT_SERVICES_EMPLOYEE_BASE_URL` takes precedence.

Promote the chart and both tags together. For rollback, restore the earlier chart and its matching tags together.
