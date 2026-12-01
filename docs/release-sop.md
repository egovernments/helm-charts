# Release SOP

How to publish a chart to `helm.digit.org`. Prescriptive and short; the "why" is in
[packaging-and-releasing.md](packaging-and-releasing.md).

---

## 1. Image tag policy (read first)

A chart pins the image it ships through **`appVersion`** in `Chart.yaml` (prod mode uses it
for both the service and its init/db-migration image). The tag you pin decides whether the
publish is a dev build or a production release.

| Release kind | `appVersion` (image tag) | Use for |
|---|---|---|
| Dev / testing | `dev-<commit>` | iterating on a chart, or a service not yet cut for release |
| **Production** | **`<release-tag>` (preferred, e.g. `v1.2.0`)** or **`master-<commit>`** | shipping to QA / UAT / prod |

> **Production rule:** a chart published for a real environment **must** pin a
> `<release-tag>` (preferred) or a `master-<commit>` image. **Never a `dev-*` tag.**
> Dev tags are mutable, built off feature branches, and not release-certified; a production
> chart must reference an immutable image built from `master` or a release tag.

Pick the tag before you open the PR, and set it in `Chart.yaml` `appVersion`.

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
- [ ] `Chart.yaml` `appVersion` follows the [image tag policy](#1-image-tag-policy-read-first)
      - a `<release-tag>` or `master-<commit>` for production; never a `dev-*` tag.
- [ ] For a **new chart**: `version` is the seed, `appVersion` is set per the policy, and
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
4. **Confirm the `require-label` check is green** (see [§7](#7-if-require-label-stays-red) if red).
5. **Merge.** CI versions, packages, publishes, updates the changelog/site, and tags the run.
6. **Verify** ([§6](#6-verify)).

---

## 5. Production release flow (end to end)

For shipping a service to a real environment, not just publishing a chart:

1. **Build the image from `master`** (or cut a release tag). The resulting tag is
   `master-<commit>` or your `<release-tag>`.
2. **Set `appVersion`** in the chart to that tag ([policy](#1-image-tag-policy-read-first)).
3. **Release the chart** via [§4](#4-release-steps) - usually a `patch` (image bump) or
   `minor`/`major` per the change.
4. **Pin it in the environment.** In the deploy repo's env file, set the service's
   `chart-version` to the just-published version. In `global.mode: prod` the chart's
   `appVersion` image is used; in `dev` an `image.tag` override wins, so a prod env must not
   override `image.tag` with a `dev-*` tag.
5. **Sync + verify** the running pods use the `master`/release image, not a dev build.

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
- [ ] (Production) the published chart's `appVersion` is a `<release-tag>` / `master-<commit>`.

---

## 7. If `require-label` stays red

- No version bump ticked -> tick exactly one.
- More than one module or project changed -> split into separate PRs.
- Form lists charts you did not touch ("added") -> your branch is off a stale `master`:
  `git fetch origin master && git rebase origin/master && git push --force-with-lease`.

More in [troubleshooting.md](troubleshooting.md).

---

## 8. Dependency-ordered releases (e.g. updating `common`)

1. **PR 1:** change `charts/<project>/common`, release it (module = `common`); note the new version.
2. **PR 2:** bump `dependencies[].version` to that `common` version in each dependent chart and
   release them. `helm dependency build` only finds the new `common` once PR 1 is published.
