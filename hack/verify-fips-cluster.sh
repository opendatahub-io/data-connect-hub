#!/usr/bin/env bash

set -euo pipefail

namespace="${1:-${OC_NAMESPACE:-}}"
deployment="${2:-rest-service}"
container="${3:-rest-server}"
tenant_id="${FIPS_TENANT_ID:-$namespace}"

if [[ -z "$namespace" ]]; then
  echo "usage: $0 NAMESPACE [DEPLOYMENT] [CONTAINER]" >&2
  echo "or set OC_NAMESPACE and optionally FIPS_TENANT_ID" >&2
  exit 2
fi

if ! command -v oc >/dev/null 2>&1; then
  echo "oc is required to verify a FIPS-enabled OpenShift cluster" >&2
  exit 1
fi

resource="deployment/$deployment"

echo "Verifying FIPS state for $resource in namespace $namespace"

host_fips="$(oc exec -n "$namespace" "$resource" -c "$container" -- \
  cat /proc/sys/crypto/fips_enabled 2>/dev/null | tr -d '[:space:]')"
if [[ "$host_fips" != "1" ]]; then
  echo "test failed: /proc/sys/crypto/fips_enabled is '$host_fips', expected '1'" >&2
  exit 1
fi

oc set env -n "$namespace" "$resource" DCH_REQUIRE_FIPS=1
oc rollout status -n "$namespace" "$resource" --timeout=5m

logs="$(oc logs -n "$namespace" "$resource" -c "$container")"

for flag in \
  context_fips \
  default_context_fips \
  provider_fips \
  cipher_suites_fips \
  kx_groups_fips \
  signature_verification_fips \
  secure_random_fips \
  key_provider_fips \
  config_fips; do
  if ! grep -Eq "(^|[ ,\"{])${flag}(=true|\":true)" <<<"$logs"; then
    echo "test failed: $flag=true was not found in service logs" >&2
    exit 1
  fi
done

oc exec -n "$namespace" "$resource" -c "$container" -- \
  curl -fsS http://127.0.0.1:8080/health >/dev/null

oc exec -n "$namespace" "$resource" -c "$container" -- \
  curl -fsS \
  -H "x-tenant-id: $tenant_id" \
  http://127.0.0.1:8080/api/v1alpha1/data/connection-types >/dev/null

echo "FIPS cluster verification passed: all runtime FIPS flags are true and REST health checks succeeded"
