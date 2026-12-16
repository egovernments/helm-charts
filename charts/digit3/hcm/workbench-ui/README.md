# Workbench UI

Serves the HCM Workbench and Campaign Manager at `/workbench-ui/`. Use the Workbench image built with `BUILD_VARIANT=workbench-ui` and `REACT_APP_GLOBAL=/workbench-ui/globalConfigs.js`. Set `appVersion` to the published image tag before the first chart release.

Set `browserConfig.STATE_LEVEL_TENANT_ID`, `LOCALE_REGION`, `KEYCLOAK_URL`, `KEYCLOAK_REALM` and `KEYCLOAK_CLIENT_ID` for the target environment. Use a public Keycloak client with an allowed redirect to the Workbench URL. Serve the UI and its config without requiring an access token so the browser can initiate login. The config is public. Changing it changes the mounted ConfigMap name and rolls the pod.