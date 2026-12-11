#!/usr/bin/env bash
# Compatibility shim: Vault is replaced by OpenBao (scripts/openbao-bootstrap.sh). The DIGIT-DevOps
# one-click workflow still calls `vault-bootstrap.sh <vault-ns> <core-ns>`; OpenBao always runs in
# namespace "openbao" (helmfiles/backbone.yaml.gotmpl), so the first argument is ignored.
# Remove once the workflow calls openbao-bootstrap.sh.
set -euo pipefail
exec bash "$(dirname "$0")/openbao-bootstrap.sh" "${OPENBAO_NAMESPACE:-openbao}" "${2:?core namespace}"
