# redis

> **Deprecated.** This chart pins Redis 7.2.4, the last BSD release: later Redis is RSALv2/SSPL (7.4) or AGPL-3.0 (8.0), which cannot be part of the Apache-2.0 DIGIT 3.0 release, and 7.2 gets no more fixes. Use [`valkey`](../valkey/README.md) instead. This chart is kept only for environments that still run Redis; it gets no new features and is not covered by the Helm licence gate's Core set.

redis for the DIGIT backbone.

## Install

```bash
helm repo add digit3-backbone https://helm.digit.org/digit3/backbone
helm repo update
helm install redis digit3-backbone/redis -n backbone -f <environment-values>.yaml
```

## Source

Migrated from `egovernments/DIGIT-DevOps` (master) `deploy-as-code/helm/charts/backbone-services/redis`.

Built on the `digit3/common` library. The image tag comes from `appVersion` (`7.2.4`) unless `global.mode: dev` and `image.tag` are set.
