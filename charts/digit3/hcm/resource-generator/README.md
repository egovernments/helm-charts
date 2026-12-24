# Resource Generator

The application consumes Plan configuration events. It uses the `resource-generator` Kafka group and has no migration container.

`useHcmnxtImages` defaults to `false`. Set it to `true` in `global.mode: dev` for HCMNXT builds.
With a `develop-<commit>` tag, the chart then selects `hcmnxt-resource-generator`.
The switch leaves custom repositories and production images unchanged.

Promote the chart and application tag together. Verify the Kafka subscriptions before testing workbook generation.
