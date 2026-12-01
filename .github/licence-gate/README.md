# Helm licence gate

DIGIT 3.0 Core ships under Apache-2.0. This check (workflow `Helm licence gate`) keeps every chart in this repo
mapped to its licence, so a chart change cannot quietly bring a GPL/AGPL/BUSL/SSPL component into Core.

| File | Owner | What it is |
|---|---|---|
| `licences.yaml` (repo root) | chart authors | every chart: `first_party` (DIGIT's own code) or `third_party` (component, package, deployed tag, SPDX licence, pinned licence text + sha256); community charts the helmfiles install under `external_charts` |
| `license-policy.json` | **licence-review owner only** | Categories A/B/X of the DIGIT 3.0 Licences Review, and licence-owner exceptions. Copied unchanged from DIGIT-DevOps #5634; keep both copies in sync |
| `check-helm-licences.py` | DevOps | the check (ported from DIGIT-DevOps #5634 for this repo's layout) |

## Two jobs

| Job | Charts | On master |
|---|---|---|
| `Helm licence check (core)` | `digit3/common`, `digit3/cluster-configs`, `digit3/core/*`, `digit3/backbone/*`, external charts with `package: core` | **required** status check (blocks merge) |
| `Helm licence check (products)` | every other module (cms, studio, health, hcm, crest, analytics, security, utilities, ...), other external charts | runs on every PR, not required |

In the products job every problem counts, including a Category X licence of an `extra` chart, so it shows what each
product still has to fix before it can join the Apache-2.0 release. `optional` and `deprecated` stay notes.

Local: `python3 .github/licence-gate/check-helm-licences.py --all --scope core` (or `products`, or `all`).

## Packages

| `package` | Meaning | Gated? |
|---|---|---|
| `core` (default) | part of the DIGIT 3.0 Core release: common, cluster-configs, core/*, and the Core backbone (cert-manager, ingress-nginx, kafka-kraft, postgresql, valkey, seaweedfs, openbao), plus the monitoring layer | yes: Category A or B, or a licence-owner exception |
| `optional` | opt-in package outside Core (Grafana/Loki observability, Argo CD, PostGIS) | reported |
| `deprecated` | replaced in Core, kept for older environments (vault, redis, minio) | reported |
| `extra` | other products and tools in this repo | reported |

Licence links of every entry are verified (pinned to a tag or commit, reachable, text matches, sha256 unchanged),
and the entry's `tag` must equal what the chart deploys (`appVersion` or a values path). Problems with core entries
fail the check; problems with other packages show up as notes in the run summary.

## Run locally

```bash
pip install pyyaml
python3 .github/licence-gate/check-helm-licences.py --all
python3 .github/licence-gate/check-helm-licences.py --pin digit3/backbone/openbao   # sha256 + licences found in a link
```

## Changing an image or adding a chart

- New DIGIT service: add its path (relative to `charts/`) to `first_party`.
- New third-party chart, or a new version of one: update its entry (`tag`, `licence_ref`, `licence_url`), then
  `--pin <key>` and paste the sha256. If the licence is not Category A or B and the chart is Core, it needs a
  licence-owner exception in `license-policy.json` (ask the licence-review owner; do not edit it yourself).
