# seaweedfs (digit3/backbone)

[SeaweedFS](https://github.com/seaweedfs/seaweedfs) (Apache-2.0) as DIGIT filestore's S3 store. It
replaces the `minio` chart (MinIO is AGPL-3.0) so DIGIT 3.0 ships under Apache-2.0.

- **Shape:** one StatefulSet pod running `weed server -s3` (master + volume + filer + S3 gateway) on a
  PVC; Service `seaweedfs` (S3 on 8333). Object names do not depend on the release name.
- **Credentials:** one S3 identity, written into the S3 config at pod start from a Secret, never from
  values or args. Share filestore's `minio` Secret (`accesskey`/`secretkey`) with `auth.existingSecret: minio`.
- **Scope:** `auth.scope: buckets` (default) allows Read/Write/List/Tagging only on the
  `provisioning.buckets`; `admin` allows everything.
- **Buckets:** a sidecar creates `provisioning.buckets` once the server answers, then idles. Not a Helm
  hook, so an install never fails on it.

## Install

```bash
helm repo add digit3-backbone https://helm.digit.org/digit3/backbone
helm repo update
helm install seaweedfs digit3-backbone/seaweedfs -n backbone -f <environment-values>.yaml
```

```yaml
seaweedfs:
  auth:
    existingSecret: minio        # filestore's Secret
  provisioning:
    buckets:
      - name: digit-filestore
```

filestore then uses `s3-endpoint: "seaweedfs.backbone:8333"`, `s3-use-ssl: "false"`,
`minio-use-ssl: "false"`, `s3-bucket: digit-filestore`.

## What DIGIT uses

putObject, getObject, statObject, removeObject, presigned GET/PUT (filestore). Checked against this
chart's rendered config with SeaweedFS 4.51: all of them work, other buckets and wrong keys are refused.

## Clouds

Same chart on every cloud, and it is what makes filestore cloud-neutral: filestore always talks S3 to
`seaweedfs.backbone:8333`. Only `persistence.storageClass` differs (`""` = the cluster's default class:
`gp3`/`gp2` on EKS, `managed-csi` on AKS, `standard-rwo` on GKE, any CSI class on-prem). To use the
cloud's own object store instead (AWS S3, GCS), point filestore at it and skip this chart (see the
filestore README); Azure Blob has no S3 API, so Azure keeps SeaweedFS.

## Switching from the minio chart

Copying existing MinIO objects is out of scope of this chart (use `mc mirror` or `rclone` between the
two S3 endpoints if needed). After filestore points at SeaweedFS, uninstall the old `minio` release
(`helmfile sync` leaves it running).

## Values

| Key | Default | Meaning |
|-----|---------|---------|
| `image.repository` / `image.tag` | `chrislusf/seaweedfs` / appVersion | Server image |
| `s3.port` | `8333` | S3 port |
| `persistence.size` / `storageClass` | `20Gi` / cluster default | Data volume |
| `volumeSizeLimitMB` / `volumeMax` | `1024` / `0` (from free disk) | Volume layout |
| `auth.existingSecret` / `existingSecretKeys` | `""` / `accesskey`, `secretkey` | Secret with the S3 keys |
| `auth.scope` | `buckets` | `buckets` or `admin` |
| `provisioning.buckets` | `[]` | Buckets to create |
| `apiIngress.enabled` / `host` | `false` / `""` | S3 API on its own host (presigned URLs from outside) |
