# minio (digit3/backbone)

> **Deprecated.** MinIO is AGPL-3.0, which cannot be part of the Apache-2.0 DIGIT 3.0 release. Use [`seaweedfs`](../seaweedfs/README.md) instead. This chart is kept only for environments that still run MinIO; it gets no new features and is not covered by the Helm licence gate's Core set.

MinIO object storage for DIGIT, based on the DIGIT-DevOps `digit-lts` chart.

- **Mode:** `replicas: 1` = standalone (`minio server /export`); `replicas > 1` = distributed over the headless Service `minio-svc`.
- **Login:** `auth.existingSecret` + `auth.existingSecretKeys`. Example: share DIGIT filestore's `minio` Secret with `{rootUser: accesskey, rootPassword: secretkey}`.
- **Buckets:** `provisioning.buckets` (`name`, `policy`). A sidecar creates them once MinIO is up. It is not a Helm hook, so an install never fails on it.
- **Objects:** `minio` (StatefulSet + S3 Service), `minio-console`, `minio-svc` (headless). Names don't depend on the release name.
- **Console / S3 ingresses:** `ingress.*` / `apiIngress.*`, off by default.
