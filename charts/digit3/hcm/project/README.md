# project

Health campaign projects, facility and product links, and field operations.

The application serves `/project`. The chart uses the `egov-config` and
`egov-service-host` ConfigMaps and the `db` Secret. The `project-db` init
container migrates the `public` schema with history table `project_schema`.

The first DEV rollout covers project creation and facility and product links.
Staff and beneficiary flows require the compatible identity and household endpoints.
