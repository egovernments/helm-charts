# valkey

[Valkey](https://valkey.io) (BSD-3-Clause) for the DIGIT backbone. It replaces the `redis` chart
so DIGIT 3.0 ships under Apache-2.0 with no Redis (RSALv2/SSPL/AGPL since 7.4) in the backbone.

## Install

```bash
helm repo add digit3-backbone https://helm.digit.org/digit3/backbone
helm repo update
helm install valkey digit3-backbone/valkey -n backbone -f <environment-values>.yaml
```

Point the services at it (cluster-configs `egov-config`): `redis-host: valkey.backbone`,
`redis-address: valkey.backbone:6379`. Kong's token-revocation plugin: `gateway.redis.host`.

## What DIGIT uses

GET/SET/SETEX/EXPIRE/SCAN, sets, streams, PUBLISH/SUBSCRIBE. No Redis 7.4+ commands and no Redis
Stack modules, so Valkey 8.1 is a drop-in replacement (callers: account, boundary, localization,
mdms-v2, individual, notification, Kong token revocation).

## Clouds

No cloud-specific settings: no volume, no cloud identity, no load balancer. The same values work on
AWS, Azure, GCP and on-prem.

## Switching from the redis chart

- Valkey starts empty (this chart has no volume). Valkey 8.0/8.1 refuse RDB files written by
  Redis 7.4+ ("Can't handle RDB format version 12"), so never mount old Redis data.
- Services running with `PUBSUB_TYPE=redis` (Kafka is the default): drain their streams first.
- After the services point at `valkey.backbone`, uninstall the old `redis` release
  (`helmfile sync` leaves it running).

Built on the `digit3/common` library. The image tag comes from `appVersion` (`8.1.11`) unless
`global.mode: dev` and `image.tag` are set.
