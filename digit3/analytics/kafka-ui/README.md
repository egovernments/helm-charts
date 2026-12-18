# kafka-ui

Web UI (kafbat/kafka-ui) for inspecting the DIGIT Kafka. Published in the `analytics`
module; deployed into `backbone-3-0` so it sits with the Kafka it inspects.

## Install

```bash
helm repo add digit3-analytics https://helm.digit.org/digit3/analytics
helm repo update
helm install kafka-ui digit3-analytics/kafka-ui -n backbone-3-0 -f <environment-values>.yaml
```

## Notes

Built on the `digit3/common` library. The image tag comes from `appVersion` (`v1.5.1`) unless `global.mode: dev` and `image.tag` are set.

Connects to the in-cluster Kafka client listener `kafka-kraft.backbone-3-0:9092` (PLAINTEXT) by default; override `kafka.bootstrapServers` / `kafka.clusterName` per environment. `SERVER_SERVLET_CONTEXT_PATH` is derived from `ingress.context` so the UI serves correctly under the ingress subpath.

kafka-ui has no authentication of its own; the ingress reaches it directly (bypassing Kong). Enable the commented `ingress.additionalAnnotations` block (oauth2-proxy `auth-url`/`auth-signin` or an IP whitelist) before exposing it, since it reveals topic contents (e.g. notifications/sms).
