# Census Service

The chart serves `/census-service` and runs Flyway before the application starts.

`useHcmnxtImages` defaults to `false`. Set it to `true` in `global.mode: dev` for HCMNXT builds.
Kargo must supply the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-census-service` and `hcmnxt-census-service-db`.
The switch leaves custom repositories and production images unchanged.

Promote the chart and both tags together. For rollback, restore the earlier chart and its matching tags together.
