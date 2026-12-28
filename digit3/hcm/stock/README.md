# stock

Health campaign stock movements and stock reconciliation.

The application serves `/stock`. The chart uses the `egov-config` and
`egov-service-host` ConfigMaps and the `db` Secret. The `stock-db` init
container migrates the `public` schema with history table `stock_schema`.

Promote Project and verify its facility links before promoting Stock.
The first DEV rollout covers facility-based stock movements and reconciliation.
Stock does not look up STAFF senders and receivers (`staff-validation-enabled: "false"`),
because DIGIT 3 has no user search API.

The values `user-host`, `staff-validation-enabled`, `cache-key-prefix` and the `search-*-url`
paths set the literal environment variables. An environment file can override each of them in the
`stock` block.

Set `cache-key-prefix` (for example to the namespace) when this deployment shares its Redis
with another environment. It needs an HCMNXT build that contains
[HCMNXT #142](https://github.com/egovernments/HCMNXT/pull/142).

## Images

The chart `appVersion` (`master-c1dc738`) is a legacy DIGIT 2 build from
health-campaign-services. It ignores `DIGIT_IDGEN_BASE_URL` and calls the DIGIT 2
IdGen at `localhost:8081`, so Stock operations that generate IDs fail with it.
It also has no `STOCK_STAFF_VALIDATION_ENABLED` switch, so it calls the DIGIT 2
user search for STAFF parties. HCMNXT has no production image (`master-<sha>` or
a release tag) yet.

To deploy, set these three values. Both tags must name the same HCMNXT build.
That build must include [HCMNXT #141](https://github.com/egovernments/HCMNXT/pull/141),
which adds the `STOCK_STAFF_VALIDATION_ENABLED` switch.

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
The chart then selects `hcmnxt-stock` and `hcmnxt-stock-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
