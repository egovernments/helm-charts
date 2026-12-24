# project

Health campaign projects, facility and product links, and field operations.

The application serves `/project`. The chart uses the `egov-config` and
`egov-service-host` ConfigMaps and the `db` Secret. The `project-db` init
container migrates the `public` schema with history table `project_schema`.

The first DEV rollout covers project creation and facility and product links.
Staff and beneficiary flows require the compatible identity and household endpoints.

The values `user-host`, `attendance-feature-enabled`, `cache-key-prefix` and the `search-*-url`
paths set the literal environment variables. An environment file can override each of them in the
`project` block. Set `attendance-feature-enabled: "false"` for a tenant that has no
`HCM-ATTENDANCE.AttendanceSessions` MDMS data, because Project create fails without it.

Set `cache-key-prefix` (for example to the namespace) when this deployment shares its Redis
with another environment. It needs an HCMNXT build that contains
[HCMNXT #142](https://github.com/egovernments/HCMNXT/pull/142).

## Images

The chart `appVersion` (`master-b3e95cd`) is a legacy DIGIT 2 build from
health-campaign-services. It ignores `DIGIT_IDGEN_BASE_URL` and calls the DIGIT 2
IdGen at `localhost:8081`, so Project create fails with it. HCMNXT has no
production image (`master-<sha>` or a release tag) yet.

To deploy, set these three values. Both tags must name the same HCMNXT build.

```yaml
global:
  mode: dev              # prod mode always uses appVersion for both images
image:
  tag: develop-<sha>     # an HCMNXT build
initContainers:
  dbMigration:
    image:
      tag: develop-<sha> # the same build
```

On unified-dev, the environment file sets `global.mode: dev`, and Kargo writes both
tags on each promotion.

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-project` and `hcmnxt-project-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
