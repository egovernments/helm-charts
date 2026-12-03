# stock

Health campaign stock movements and stock reconciliation.

The application serves `/stock`. The chart uses the `egov-config` and
`egov-service-host` ConfigMaps and the `db` Secret. The `stock-db` init
container migrates the `public` schema with history table `stock_schema`.

Promote Project and verify its facility links before promoting Stock.
The first DEV rollout covers facility-based stock movements and reconciliation.
Stock does not look up STAFF senders and receivers (`STOCK_STAFF_VALIDATION_ENABLED=false`),
because DIGIT 3 has no user search API.
