# pgadmin

pgadmin for the DIGIT backbone.

## Install

```bash
helm repo add digit3-analytics https://helm.digit.org/digit3/analytics
helm repo update
helm install pgadmin digit3-analytics/pgadmin -n analytics -f <environment-values>.yaml
```

## Source

Migrated from `egovernments/DIGIT-DevOps` (master) `deploy-as-code/helm/charts/backbone-services/pgadmin`.

Built on the `digit3/common` library. The image tag comes from `appVersion` (`v4.7.7`) unless `global.mode: dev` and `image.tag` are set.
