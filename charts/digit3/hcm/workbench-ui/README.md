# Workbench UI

Serves the HCM Workbench and Campaign Manager at `/workbench-ui/`. Use the Workbench image built with `BUILD_VARIANT=workbench-ui` and `REACT_APP_GLOBAL=/workbench-ui/globalConfigs.js`. Set `appVersion` to the published image tag before the first chart release.

Set `browserConfig.STATE_LEVEL_TENANT_ID`, `LOCALE_REGION`, `KEYCLOAK_URL`, `KEYCLOAK_REALM` and `KEYCLOAK_CLIENT_ID` for the target environment. Use a public Keycloak client with an allowed redirect to the Workbench URL. Serve the UI and its config without requiring an access token so the browser can initiate login. The config is public. Changing it changes the mounted ConfigMap name and rolls the pod.

## HCMNXT images

Production uses `hcmnxt-workbench-ui` with the chart's `appVersion`. Dev mode uses the same image when `image.tag` is empty or matches `appVersion`.

For other tags in dev mode, `useHcmnxtImages` defaults to `false` to preserve the existing `workbench-ui` repository.
Set it to `true` when Kargo supplies a `develop-<commit>` tag from `hcmnxt-workbench-ui`.
The chart preserves custom repositories.
For rollback, restore the previous chart and its matching image tags together.
