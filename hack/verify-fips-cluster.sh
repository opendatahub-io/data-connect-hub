#!/usr/bin/env bash

set -euo pipefail

namespace="${1:-${OC_NAMESPACE:-}}"
rest_deployment="${2:-${REST_DEPLOYMENT:-rest-service}}"
rest_container="${3:-${REST_CONTAINER:-rest-server}}"
flight_deployment="${4:-${FLIGHT_DEPLOYMENT:-flight-service}}"
flight_container="${5:-${FLIGHT_CONTAINER:-flight-server}}"
tenant_id="${6:-${FIPS_TENANT_ID:-$namespace}}"
flight_pod_selector="${FLIGHT_POD_SELECTOR:-app.kubernetes.io/name=flight-service}"
flight_grpc_port="${FLIGHT_GRPC_PORT:-8443}"
flight_tls="${FLIGHT_TLS:-true}"

if [[ -z "$namespace" ]]; then
  echo "usage: $0 NAMESPACE [REST_DEPLOYMENT] [REST_CONTAINER] [FLIGHT_DEPLOYMENT] [FLIGHT_CONTAINER] [TENANT_ID]" >&2
  echo "or set OC_NAMESPACE; optional REST_/FLIGHT_ deployment and container variables; and FIPS_TENANT_ID" >&2
  exit 2
fi

if ! command -v oc >/dev/null 2>&1; then
  echo "oc is required to verify a FIPS-enabled OpenShift cluster" >&2
  exit 1
fi

verify_runtime_fips() {
  local service="$1"
  local deployment="$2"
  local container="$3"
  local resource="deployment/$deployment"

  echo "Verifying FIPS state for $resource in namespace $namespace"

  local host_fips
  host_fips="$(oc exec -n "$namespace" "$resource" -c "$container" -- \
    cat /proc/sys/crypto/fips_enabled 2>/dev/null | tr -d '[:space:]')"
  if [[ "$host_fips" != "1" ]]; then
    echo "test failed: $service /proc/sys/crypto/fips_enabled is '$host_fips', expected '1'" >&2
    exit 1
  fi

  oc set env -n "$namespace" "$resource" --containers="$container" DCH_REQUIRE_FIPS=1
  oc rollout status -n "$namespace" "$resource" --timeout=5m

  local logs
  logs="$(oc logs -n "$namespace" "$resource" -c "$container")"

  local flag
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
      echo "test failed: $service did not report $flag=true in its logs" >&2
      exit 1
    fi
  done
}

verify_rest_health() {
  local deployment="$1"
  local container="$2"
  local resource="deployment/$deployment"

  oc exec -n "$namespace" "$resource" -c "$container" -- \
    curl -fsS http://127.0.0.1:8080/health >/dev/null

  oc exec -n "$namespace" "$resource" -c "$container" -- \
    curl -fsS \
    -H "x-tenant-id: $tenant_id" \
    http://127.0.0.1:8080/api/v1alpha1/data/connection-types >/dev/null
}

verify_flight_health() {
  local deployment="$1"
  local container="$2"

  if ! command -v grpcurl >/dev/null 2>&1; then
    echo "grpcurl is required to verify flight-service gRPC health" >&2
    exit 1
  fi

  local pod
  pod="$(oc get pod -n "$namespace" -l "$flight_pod_selector" \
    --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}')"
  if [[ -z "$pod" ]]; then
    echo "test failed: no running pod found for deployment/$deployment" >&2
    exit 1
  fi

  oc wait -n "$namespace" --for=condition=Ready "pod/$pod" --timeout=1m

  local grpcurl_tls_args=(-insecure)
  if [[ "$flight_tls" != "true" ]]; then
    grpcurl_tls_args=(-plaintext)
  fi

  local local_port port_forward_pid port_forward_output
  local_port="$((20000 + RANDOM % 20000))"
  port_forward_output="$(mktemp)"
  oc port-forward -n "$namespace" "$pod" "${local_port}:${grpc_port}" \
    >"$port_forward_output" 2>&1 &
  port_forward_pid=$!

  cleanup_port_forward() {
    kill "$port_forward_pid" >/dev/null 2>&1 || true
    wait "$port_forward_pid" 2>/dev/null || true
    rm -f "$port_forward_output"
  }
  trap cleanup_port_forward RETURN

  local response
  local attempt
  response=""
  for attempt in {1..30}; do
    if response="$(grpcurl -max-time 5 "${grpcurl_tls_args[@]}" "127.0.0.1:${local_port}" grpc.health.v1.Health/Check 2>/dev/null)"; then
      break
    fi
    sleep 1
  done

  if [[ -z "$response" ]]; then
    echo "test failed: Flight gRPC health check did not succeed" >&2
    cat "$port_forward_output" >&2 || true
    return 1
  fi

  if ! grep -Fq '"status": "SERVING"' <<<"$response"; then
    echo "test failed: Flight gRPC health check did not report SERVING" >&2
    echo "$response" >&2
    return 1
  fi
}

verify_runtime_fips "rest-service" "$rest_deployment" "$rest_container"
verify_rest_health "$rest_deployment" "$rest_container"

verify_runtime_fips "flight-service" "$flight_deployment" "$flight_container"
verify_flight_health "$flight_deployment" "$flight_container"

echo "FIPS cluster verification passed: REST and Flight report FIPS and their health checks succeeded"
