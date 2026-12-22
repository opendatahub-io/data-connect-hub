#!/usr/bin/env bash
# Verify binary downloads respect the configured size limit.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/lib.sh"

# The e2e test downloads from a uri connection, so the limit is set on the
# uri connector.
connector="uri"

if ! has_connector "$connector"; then
    echo "ERROR: the binary limit e2e test uses the uri connector; uri must be included in CI_ENABLED_CONNECTORS" >&2
    exit 1
fi

# The URI test server seeds api/binary.dat at 21 bytes and api/tiny.dat at
# 5 bytes, so a 10 byte limit rejects the first and serves the second.
limit_bytes=10
uri_origin="https://${URI_SERVER_NAME:-dch-e2e-uri-server}.${CI_TENANT_NAMESPACE}.svc:8443"

echo "=== Setting a ${limit_bytes} byte binary download limit on ${connector} ==="
kubectl patch "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
    -n "$CI_INFRA_NAMESPACE" \
    --type=merge \
    -p "{\"spec\":{\"flightService\":{\"connectors\":[{\"name\":\"${connector}\",\"enabled\":true,\"maxBinaryResponseBytes\":${limit_bytes},\"allowedOrigins\":[\"${uri_origin}\"],\"allowAllOrigins\":false}]}}}"

generation=$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
    -n "$CI_INFRA_NAMESPACE" \
    -o jsonpath='{.metadata.generation}')

echo "=== Waiting for DataConnectService reconcile ==="
kubectl wait \
    --for="jsonpath={.status.observedGeneration}=${generation}" \
    "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
    -n "$CI_INFRA_NAMESPACE" \
    --timeout=180s

# The single-node Kind cluster cannot temporarily run both the old and new
# one-replica Flight deployments during a rolling update. Use Recreate for
# this test rollout so Kubernetes stops the old pod before starting the new one.
kubectl patch deployment "$CI_FLIGHT_SERVICE_NAME" \
    -n "$CI_INFRA_NAMESPACE" \
    --type=merge \
    -p '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}'

if ! kubectl wait \
    --for=jsonpath='{.status.phase}'=Ready \
    "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
    -n "$CI_INFRA_NAMESPACE" \
    --timeout=180s; then
    kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        -o yaml || true
    echo "ERROR: DataConnectService did not become Ready after setting the binary limit" >&2
    exit 1
fi

echo "=== Waiting for Flight Service rollout ==="
kubectl rollout status "deployment/${CI_FLIGHT_SERVICE_NAME}" \
    -n "$CI_INFRA_NAMESPACE" \
    --timeout=180s

echo "=== Verifying Flight Service config.toml after Ready ==="
config_toml=$(kubectl get "configmap/${CI_FLIGHT_SERVICE_NAME}-config" \
    -n "$CI_INFRA_NAMESPACE" \
    -o jsonpath='{.data.config\.toml}')
printf '%s\n' "$config_toml"
connector="$connector" expected_limit="$limit_bytes" config_toml="$config_toml" python3 - <<'PY'
import os
import tomllib

config = tomllib.loads(os.environ["config_toml"])
connector_name = os.environ["connector"]
connector = config.get("connectors", {}).get(connector_name)
if connector is None:
    raise SystemExit(f"[connectors.{connector_name}] is missing from config.toml")
if connector.get("max_binary_response_bytes") != int(os.environ["expected_limit"]):
    raise SystemExit(
        f"[connectors.{connector_name}].max_binary_response_bytes is "
        f"{connector.get('max_binary_response_bytes')}, expected {os.environ['expected_limit']}"
    )

print(f"Verified [connectors.{connector_name}].max_binary_response_bytes = {os.environ['expected_limit']}")
PY

restore_limit() {
    echo "=== Restoring the default binary download limit ==="
    kubectl patch "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        --type=merge \
        -p "{\"spec\":{\"flightService\":{\"connectors\":[{\"name\":\"${connector}\",\"enabled\":true,\"maxBinaryResponseBytes\":null,\"allowedOrigins\":[\"${uri_origin}\"],\"allowAllOrigins\":false}]}}}" \
        || return 0
    generation=$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        -o jsonpath='{.metadata.generation}')
    kubectl wait \
        --for="jsonpath={.status.observedGeneration}=${generation}" \
        "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        --timeout=180s || return 0
    kubectl wait \
        --for=jsonpath='{.status.phase}'=Ready \
        "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        --timeout=180s || return 0
    kubectl rollout status "deployment/${CI_FLIGHT_SERVICE_NAME}" \
        -n "$CI_INFRA_NAMESPACE" \
        --timeout=180s || return 0
}
trap restore_limit EXIT

echo "=== Running binary download size limit E2E test ==="
DCH_BINARY_LIMIT_BYTES="$limit_bytes" \
    "$CI_REPO_ROOT/e2e/.venv/bin/pytest" \
    "$CI_REPO_ROOT/e2e/scenarios/test_binary_limit.py" \
    -v \
    -s
