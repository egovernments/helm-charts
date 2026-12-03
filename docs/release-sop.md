# Release SOP

How to publish a chart to `helm.digit.org`. Prescriptive and short; the "why" is in
[packaging-and-releasing.md](packaging-and-releasing.md).

> **Releasing a chart is always a PRODUCTION action.** There is no "dev release." Dev and
> testing images are **never** packaged into a chart - a dev environment runs them with a
> deploy-time override, not by publishing a chart (see §1).

Before you start, confirm you actually need a release - only a change under `charts/` does:
[Do I need to release a chart?](packaging-and-releasing.md#do-i-need-to-release-a-chart) and
[What to release for a new service or product](packaging-and-releasing.md#what-to-release-for-a-new-service-or-product).

---

## 1. Image tag policy (read first)

A chart pins the image it ships through **`appVersion`** in `Chart.yaml`. In the default
`global.mode: prod`, that `appVersion` is the image that runs (service **and** its init /
db-migration image).

**Rule:** `appVersion` must be a production tag:

- a **`<release-tag>`** (preferred) - e.g. `v1.2.0`, or the upstream version for a wrapped
  image (`0.23.0`, `v0.58.22`), **or**
- **`master-<commit>`** - a build from `master`.

**Never** a `dev-*`, feature-branch, `snapshot`, or `latest` tag.

**Running a dev build is a deploy-time concern, not a release.** In a dev environment, set
`global.mode: dev` and override `image.tag` in that environment's values file; the chart you
deploy still carries a production `appVersion`, you just run a different image on top. So you
never publish a chart to test a dev build.

> **Enforced by CI:** the **`appversion-policy`** check fails any PR whose changed chart pins a
> non-production `appVersion` (anything that isn't `master-<commit>` or a release/semver tag).
> A `dev-*` tag will be rejected - fix `appVersion` before the PR can merge.

---

## 2. Golden rules

- **One project + one module per PR.** Several service charts inside that one module are fine.
- **Branch off the latest `master`.** A stale branch makes the release form list the wrong charts.
- **Publish dependencies first.** Publish/bump `common` (or any dependency) before the charts
  that use it, and point `dependencies[].version` at a version that already exists.
- **Everything is a PR.** No direct pushes to `master`, no manual packaging or tagging.
- **Don't touch the release form block.** The `<!-- RELEASE-FORM -->` in the PR description is
  managed by a workflow. If you delete it, push any commit (or reopen the PR) to re-inject it;
  your ticks are preserved.

---

## 3. Pre-flight checklist

- [ ] `git checkout master && git pull` - start from the latest master.
- [ ] `git checkout -b <type>/<short-name>` - a fresh branch.
- [ ] Changes are limited to **one** `charts/<project>/<module>/...` module.
- [ ] `Chart.yaml` `appVersion` is a **production** tag per [§1](#1-image-tag-policy-read-first)
      (`<release-tag>` or `master-<commit>`; never `dev-*`). The `appversion-policy` check enforces this.
- [ ] For a **new chart**: `version` is the seed, `appVersion` follows the policy, and
      `dependencies[].version` points at a **published** `common` version.
- [ ] No vendored `charts/` dir or `Chart.lock` committed.
- [ ] A `README.md` documenting the chart's values is present (rendered on the registry site).
- [ ] (Recommended) `helm dependency build` + `helm lint` + `helm template` pass locally.

---

## 4. Release steps

1. **Push the branch and open a PR to `master`.**
2. **Refresh the PR after a few seconds.** The bot appends the **Release selection** form;
   project and module are auto-ticked - verify they are correct.
3. **Tick exactly one version bump:**
   - `major` - breaking change (removed/renamed values, incompatible template), or a 1.0.0 baseline
   - `minor` - backwards-compatible feature / new values / template addition
   - `patch` - fix, image-tag bump, config tweak

   *(A chart's first publish seeds its version from `Chart.yaml`, but still tick one - the gate
   requires it and it is recorded in the changelog.)*
4. **Confirm the checks are green** - `require-label` **and** `appversion-policy`
   (see [§7](#7-if-a-check-stays-red) if red).
5. **Merge.** CI versions, packages, publishes, updates the changelog/site, and tags the run.
6. **Verify** ([§6](#6-verify)).

---

## 5. Shipping a service to an environment (end to end)

Releasing the chart is only half of it - here is build to running pod:

1. **Build the image from `master`** (or cut a release tag) → the tag is `master-<commit>` or
   your `<release-tag>`.
2. **Set `appVersion`** to that tag and **release the chart** ([§4](#4-release-steps)).
3. **Pin it in the environment.** In the deploy repo's env file, set the service's
   `chart-version` to the just-published version.
4. **Prod vs dev at deploy time:**
   - **Production:** `global.mode: prod` (default) → the chart's `appVersion` image runs. Do **not**
     set an `image.tag` override.
   - **Dev/testing:** `global.mode: dev` + `image.tag: <dev-xxxxx>` in that env's values → runs the
     dev image on top of the same (production-`appVersion`) chart. No separate chart publish.
5. **Sync + verify** the running pods use the intended image.

---

## 6. Verify

```bash
helm repo add <project>-<module> https://helm.digit.org/<project>/<module>
helm repo update
helm search repo <project>-<module>                                       # new version listed
curl -sI https://helm.digit.org/<project>/<module>/<svc>/<svc>-<ver>.tgz  # HTTP 200
```

- [ ] New version shows in `helm search repo`.
- [ ] The `.tgz` returns HTTP 200.
- [ ] Chart + changelog entry appear on `https://helm.digit.org/<project>/<module>/`.
- [ ] The traceability tag `"<project>/<module>/PR-<number>"` exists.
- [ ] The published `appVersion` is a `<release-tag>` / `master-<commit>` (never `dev-*`).

---

## 7. If a check stays red

- **`require-label`** - no version bump ticked → tick exactly one. More than one module/project
  changed → split into separate PRs. Form lists charts you did not touch ("added") → your branch
  is off a stale `master`: `git fetch origin master && git rebase origin/master && git push --force-with-lease`.
- **`appversion-policy`** - a changed chart's `appVersion` is a non-production tag (e.g. `dev-*`).
  Set it to a `<release-tag>` or `master-<commit>` ([§1](#1-image-tag-policy-read-first)).

More in [troubleshooting.md](troubleshooting.md).

---

## 8. Dependency-ordered releases (e.g. updating `common`)

1. **PR 1:** change `charts/<project>/common`, release it (module = `common`); note the new version.
2. **PR 2:** bump `dependencies[].version` to that `common` version in each dependent chart and
   release them. `helm dependency build` only finds the new `common` once PR 1 is published.
