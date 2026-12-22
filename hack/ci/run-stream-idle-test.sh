#!/usr/bin/env bash
# Run only against the disposable cluster created by the E2E workflow.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/lib.sh"

if ! has_connector postgres; then
    echo "Skipping stream cleanup test because postgres is disabled"
    exit 0
fi

if [[ "$(kubectl config current-context)" != "kind-$CI_KIND_CLUSTER_NAME" ]]; then
    echo "Expected the disposable kind-$CI_KIND_CLUSTER_NAME context" >&2
    exit 1
fi
if ! grep -q '^DCH_PG_SECRET=.' "$CI_REPO_ROOT/e2e/.env"; then
    echo "Run the E2E setup with PostgreSQL enabled first" >&2
    exit 1
fi

resource="dataconnectservices.dataconnecthub.opendatahub.io/$CI_DCS_CR_NAME"
original=$(kubectl get "$resource" -n "$CI_SVC_NAMESPACE" -o json | jq -c '.spec.flightService.connectors')
idle_secs=5
idle_connectors='["postgres"]'
for name in s3 elasticsearch neo4j; do
    if has_connector "$name"; then
        idle_connectors=$(jq -c --arg name "$name" '. + [$name]' <<<"$idle_connectors")
    fi
done

set_connectors() {
    local generation
    generation=$(kubectl patch "$resource" -n "$CI_SVC_NAMESPACE" --type=merge \
        -p "{\"spec\":{\"flightService\":{\"connectors\":$1}}}" -o jsonpath='{.metadata.generation}')
    kubectl wait "$resource" -n "$CI_SVC_NAMESPACE" \
        --for="jsonpath={.status.observedGeneration}=$generation" --timeout=180s
    # The single-node Kind cluster cannot host two Flight pods during rollout.
    kubectl patch deployment "$CI_FLIGHT_SERVICE_NAME" -n "$CI_SVC_NAMESPACE" --type=merge \
        -p '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}'
    kubectl wait "$resource" -n "$CI_SVC_NAMESPACE" --for="jsonpath={.status.phase}=Ready" --timeout=180s
    kubectl rollout status "deployment/$CI_FLIGHT_SERVICE_NAME" -n "$CI_SVC_NAMESPACE" --timeout=180s
}

# The PIT checks query Elasticsearch directly. Pass its credentials to pytest
# only: e2e/.env deliberately holds just the secret name.
es_env=()
if has_connector elasticsearch; then
    es_env=(
        "DCH_TENANT_ES_URI=$(tenant_es_uri)"
        "DCH_TENANT_ES_NAMESPACE=$CI_TENANT_NAMESPACE"
        "DCH_TENANT_ES_USERNAME=elastic"
        "DCH_TENANT_ES_PASSWORD=$CI_TENANT_ES_PASSWORD"
    )
fi

trap 'set_connectors "$original"' EXIT
for request in default 0s; do
    echo "Checking PostgreSQL stream cleanup with requestTimeout=$request"
    connectors=$(jq -c --arg request "$request" --arg idle "${idle_secs}s" --argjson names "$idle_connectors" '
        ((. // []) | map(select(.name as $name | $names | index($name) | not))) +
        ($names | map({name: ., enabled: true, readTimeout: $idle}
            + (if . == "postgres" and $request != "default" then {requestTimeout: $request} else {} end)))
    ' <<<"$original")
    selection="not stream_default"
    [[ "$request" == "default" ]] && selection="not stream_uncapped"
    set_connectors "$connectors"
    if ! env ${es_env[@]+"${es_env[@]}"} \
        DCH_STREAM_TEST_IDLE_SECS="$idle_secs" DCH_STREAM_TEST_REQUEST_TIMEOUT="$request" \
        "$CI_REPO_ROOT/e2e/.venv/bin/pytest" "$CI_REPO_ROOT/e2e/scenarios/test_stream_idle.py" -v -m "$selection"; then
        # The EXIT trap restores the connectors, which recreates the Flight pod.
        dump_flight_logs
        exit 1
    fi
done
