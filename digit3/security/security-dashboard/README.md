# security-dashboard

Centralized **Trivy vulnerability dashboard** across GitHub orgs/repos: an
`Org > Repo > Service > Vulnerability` tree with a per-service secured-score,
per-branch gates, trends over time, and a CI **ingest API** so the build
pipeline updates the dashboard itself.

This chart **is** the dashboard - a Django + DRF app packaged as
`egovio/security-dashboard`. No upstream dependency. It serves under a
context-path (default `/dashboard`), so an ingress can mount it behind any host
without stripping the prefix.

## Install

```bash
helm repo add digit3-security https://helm.digit.org/digit3/security
helm upgrade --install security-dashboard digit3-security/security-dashboard \
  -n security --create-namespace \
  --set host=security.digit.org \
  --set postgres.host=<pg-host> \
  --set secrets.existingSecret=security-dashboard
```

Served at `https://<host>/<contextPath>` (e.g. `https://security.digit.org/dashboard`).

## Key values

| Key | Default | Notes |
|-----|---------|-------|
| `image.repository` / `image.tag` | `egovio/security-dashboard` / `""` | tag falls back to `.Chart.AppVersion` (`v0.0.1`) |
| `host` | `security.digit.org` | public domain; auto-added to ALLOWED_HOSTS + CSRF |
| `contextPath` | `dashboard` | base path; app serves un-stripped (no rewrite) |
| `ingress.enabled` / `className` / `tls` | `true` / `nginx` / on | path is `/<contextPath>` Prefix |
| `config.branches` / `defaultBranch` | `master,develop` / `master` | per-repo branch gates offered in the switcher |
| `config.codeWeight` / `imageWeight` | `0.4` / `0.6` | secured-% weighting (mirrors the scan engine) |
| `config.estate.repos` | HCS, DIGIT-Core, DIGIT-Studio | **curated list** of repos shown; names, `org/name`, or URLs |
| `config.estate.defaultOrg` | `egovernments` | org applied to bare repo names |
| `config.staleAfterDays` | `7` | a repo/service unseen this long gets a `stale` badge |
| `config.buildDispatchEnabled` | `false` | Code Build dispatcher; keep OFF until oauth2-proxy + per-user check is live |
| `postgres.enabled` / `host` | `true` / `""` | external Postgres recommended; SQLite + `persistence` otherwise |
| `secrets.*` | create-from-values | `DJANGO_SECRET_KEY`, `INGEST_TOKEN`, `GITHUB_TOKEN`; or `existingSecret` |
| `resources` | 100m/192Mi - 500m/512Mi | |

Every setting is also exposed as an env var via the ConfigMap/Secret (12-factor).

## Secrets

Create from values (`secrets.create: true`) or point at an existing Secret
(`secrets.existingSecret`). When set, the existing Secret must carry:

- `DJANGO_SECRET_KEY`
- `INGEST_TOKEN` - bearer token the ingest API requires (optional; omit to disable auth)
- `POSTGRES_PASSWORD` - when `postgres.enabled` (or use `postgres.passwordSecret` to reuse a shared `db` secret)
- `GITHUB_TOKEN` - read-only, only when estate auto-discovery or the Code Build dispatcher is used

## CI -> dashboard (live data)

The reusable-build engine POSTs each Trivy scan to the dashboard instead of a
manual import - one request per service per kind:

```
POST https://<host>/<contextPath>/api/v1/ingest/
Authorization: Bearer <INGEST_TOKEN>      # only when secrets.ingestToken is set
{ organization, repository, service, kind: code|image, branch, run_id, report }
```

`report` accepts native Trivy JSON (`{"Results":[...]}`) or a simplified
`{"findings":[...]}`. Re-posting the same `(service, kind, branch)` replaces that
scan and appends a trend snapshot. Set the token as a GitHub Actions secret and
the URL as a repo/org variable; nothing is hardcoded.
