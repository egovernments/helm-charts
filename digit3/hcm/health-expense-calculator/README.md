# health-expense-calculator

## HCMNXT development images

`useHcmnxtImages` defaults to `false`. Set it to `true` with `global.mode: dev` for HCMNXT builds.
Kargo supplies the same `develop-<commit>` tag for `image.tag` and `initContainers.dbMigration.image.tag`.
The chart then selects `hcmnxt-health-expense-calculator` and `hcmnxt-health-expense-calculator-db`.
Production images and custom repositories stay unchanged.
For rollback, restore the previous chart and its matching image tags together.
