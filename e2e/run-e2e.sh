#!/usr/bin/env bash
# e2e/run-e2e.sh — One-stop E2E test runner for Data Connect Hub.
#
# Reads configuration from a file, prepares K8s resources, installs
# dependencies, and runs pytest.
#
# Usage:
#   ./e2e/run-e2e.sh e2e/env.local
#   make e2e-test ENV=e2e/env.local

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# -------------------------------------------------------------------
# Parse input
# -------------------------------------------------------------------

if [[ $# -lt 1 ]]; then
    echo "Usage: $0 <config-file> [pytest-args...]" >&2
    echo "" >&2
    echo "  Copy e2e/env.example to e2e/env.local, fill in your values," >&2
    echo "  then run:  $0 e2e/env.local" >&2
    exit 1
fi

CONFIG_FILE="$1"
shift

if [[ ! -f "$CONFIG_FILE" ]]; then
    echo "ERROR: config file not found: $CONFIG_FILE" >&2
    exit 1
fi

# Source the config file (only export known variables)
set -a
# shellcheck source=/dev/null
source "$CONFIG_FILE"
set +a

# -------------------------------------------------------------------
# Validate required variables
# -------------------------------------------------------------------
: "${DCH_SERVICE_NAMESPACE:?DCH_SERVICE_NAMESPACE is required (set it in $CONFIG_FILE)}"
: "${DCH_GATEWAY_ENDPOINT:?DCH_GATEWAY_ENDPOINT is required (set it in $CONFIG_FILE)}"
: "${DCH_TENANT_ID:?DCH_TENANT_ID is required (set it in $CONFIG_FILE)}"
: "${DCH_FLIGHT_SA:?DCH_FLIGHT_SA is required (set it in $CONFIG_FILE)}"
: "${DCH_REST_SA:?DCH_REST_SA is required (set it in $CONFIG_FILE)}"

# -------------------------------------------------------------------
# Configuration defaults
# -------------------------------------------------------------------
# Only declare optional variables here when the runner provides a default.
# Optional variables without a runner default must remain unset and be
# guarded at each use with ${VAR:-...} or an explicit presence check.
# Required variables are validated above and do not receive defaults here.

# Optional - DCH Service
DCH_INSECURE="${DCH_INSECURE:-true}"
DCH_GATEWAY_AUTH_REQUIRED="${DCH_GATEWAY_AUTH_REQUIRED:-false}"
DCH_NO_ACCESS_NAMESPACE="${DCH_NO_ACCESS_NAMESPACE:-dch-e2e-no-access}"
DCH_NEIGHBOR_TENANT_ID="${DCH_NEIGHBOR_TENANT_ID:-dch-e2e-neighbor}"
DCH_GLOBAL_NAMESPACE="${DCH_GLOBAL_NAMESPACE:-dch-e2e-global}"
DCH_GROUP_MEMBER_NAMESPACE="${DCH_GROUP_MEMBER_NAMESPACE:-dch-e2e-group-member}"

# Tenancy tests need three distinct namespaces: the runner grants the e2e user
# access to the tenant and the neighbor tenant, and none in the no-access one.
# Global namespace tests label and unlabel their own namespace, so it must not
# be any of those either. The group namespace holds the group-member persona,
# whose access is granted to every ServiceAccount in it, so sharing it with
# another namespace would hand that access to other personas.
if [[ "$(printf '%s\n' "$DCH_TENANT_ID" "$DCH_NEIGHBOR_TENANT_ID" "$DCH_NO_ACCESS_NAMESPACE" \
        "$DCH_GLOBAL_NAMESPACE" "$DCH_GROUP_MEMBER_NAMESPACE" | sort | uniq -d)" != "" ]]; then
    echo "ERROR: DCH_TENANT_ID, DCH_NEIGHBOR_TENANT_ID, DCH_NO_ACCESS_NAMESPACE, DCH_GLOBAL_NAMESPACE, and DCH_GROUP_MEMBER_NAMESPACE must be distinct" >&2
    exit 1
fi
# Out-of-box connection types belong to the DCH service namespace. The tenants
# must differ from it, or the tests that read those types from other tenants
# would read them from their own namespace and prove nothing.
for ns in "$DCH_TENANT_ID" "$DCH_NEIGHBOR_TENANT_ID"; do
    if [[ "$ns" == "$DCH_SERVICE_NAMESPACE" ]]; then
        echo "ERROR: DCH_TENANT_ID and DCH_NEIGHBOR_TENANT_ID must differ from DCH_SERVICE_NAMESPACE, which holds the out-of-box connection types" >&2
        exit 1
    fi
done
if [[ "$DCH_GROUP_MEMBER_NAMESPACE" == "$DCH_SERVICE_NAMESPACE" ]]; then
    echo "ERROR: DCH_GROUP_MEMBER_NAMESPACE must differ from DCH_SERVICE_NAMESPACE: every ServiceAccount in it receives the group grants" >&2
    exit 1
fi

# AWS S3 connector
DCH_S3_SEED_DATASET="${DCH_S3_SEED_DATASET:-false}"
DCH_S3_SEED_IMAGE="${DCH_S3_SEED_IMAGE:-docker.io/amazon/aws-cli:2.31.0}"

# Milvus connector
E2E_FIPS_MILVUS_ENABLED="${E2E_FIPS_MILVUS_ENABLED:-false}"

# Elasticsearch connector
DCH_TENANT_ES_NAMESPACE="${DCH_TENANT_ES_NAMESPACE:-$DCH_TENANT_ID}"

# Neo4j connector
DCH_TENANT_NEO4J_USERNAME="${DCH_TENANT_NEO4J_USERNAME:-dch_reader}"
DCH_TENANT_NEO4J_PASSWORD="${DCH_TENANT_NEO4J_PASSWORD:-dch_readonly}"

# URI connector
DCH_TENANT_URI_DEPLOY_SERVER="${DCH_TENANT_URI_DEPLOY_SERVER:-true}"
DCH_E2E_ROLLOUT_RECREATE="${DCH_E2E_ROLLOUT_RECREATE:-false}"

# Sample custom connector (deployed by hack/ci/deploy-dch.sh; the connector
# deployment and its registered connection type already exist — the runner
# only prepares the credentials secret and SA access).
DCH_DCS_CR_NAME="${DCH_DCS_CR_NAME:-default-dcs}"
DCH_SAMPLE_CONNECTOR_ENABLED="${DCH_SAMPLE_CONNECTOR_ENABLED:-false}"
SAMPLE_ENTRY_NAME="${SAMPLE_ENTRY_NAME:-sample}"

# The e2e user runs most tests and holds dch-read-write and dch-secret-export.
E2E_SA_NAME="dch-e2e-user"
# Personas: ServiceAccounts holding a fixed slice of permissions, used by the
# auth, export, and permission tests (tests/test_rbac.py) to check what each
# grant allows and denies. Their tokens are DCH_PERSONA_<NAME>_AUTH_TOKEN.
PERSONA_SECRET_READER_SA_NAME="dch-e2e-persona-secret-reader"
PERSONA_DENIED_SA_NAME="dch-e2e-persona-denied"
PERSONA_READER_SA_NAME="dch-e2e-persona-reader"
PERSONA_METADATA_ONLY_SA_NAME="dch-e2e-persona-metadata-only"
PERSONA_DATA_STORE_ONLY_SA_NAME="dch-e2e-persona-data-store-only"
PERSONA_CONNECTIONS_ONLY_SA_NAME="dch-e2e-persona-connections-only"
PERSONA_TYPES_ONLY_SA_NAME="dch-e2e-persona-types-only"
# The group-member persona lives in DCH_GROUP_MEMBER_NAMESPACE and holds no direct
# binding: all its access comes from RoleBindings to the group
# system:serviceaccounts:<DCH_GROUP_MEMBER_NAMESPACE>.
PERSONA_GROUP_MEMBER_SA_NAME="dch-e2e-persona-group-member"
PG_SECRET="dch-e2e-pg-creds"
S3_SECRET="dch-e2e-s3-creds"
S3_EMPTY_REGION_SECRET="dch-e2e-s3-creds-empty-region"  # gitleaks:allow # nosemgrep: generic-hardcoded-secret
S3_WRONG_REGION_SECRET="dch-e2e-s3-creds-wrong-region"  # gitleaks:allow # nosemgrep: generic-hardcoded-secret
MILVUS_SECRET="dch-e2e-milvus-creds"
ES_BASIC_SECRET="dch-e2e-es-basic-creds"
ES_APIKEY_SECRET="dch-e2e-es-apikey-creds"
NEO4J_SECRET="dch-e2e-neo4j-creds"
URI_SECRET="dch-e2e-uri-creds"
URI_SERVER_NAME="dch-e2e-uri-server"
SAMPLE_SECRET="dch-e2e-sample-creds" # nosemgrep: generic-hardcoded-secret
ENV_FILE="$SCRIPT_DIR/.env"

# -------------------------------------------------------------------
# Setup: namespaces and service accounts
# -------------------------------------------------------------------

setup_namespaces() {
    kubectl create namespace "$DCH_TENANT_ID" 2>/dev/null || true
    kubectl create namespace "$DCH_NO_ACCESS_NAMESPACE" 2>/dev/null || true
    kubectl create namespace "$DCH_NEIGHBOR_TENANT_ID" 2>/dev/null || true

    # Mark the tenant namespaces as DCH tenants. The dc-controller watches
    # this label and reconciles the REST service's secret-access RoleBinding
    # into each labelled namespace; see wait_for_tenant_bindings.
    local ns
    for ns in "$DCH_TENANT_ID" "$DCH_NEIGHBOR_TENANT_ID"; do
        kubectl label namespace "$ns" --overwrite dataconnecthub.opendatahub.io/tenant=true >/dev/null
    done
    if [[ -z "${DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN:-}" ]]; then
        kubectl create namespace "$DCH_GROUP_MEMBER_NAMESPACE" 2>/dev/null || true
    fi
}

setup_user_accounts() {
    if [[ -z "${DCH_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$E2E_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_SECRET_READER_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_SECRET_READER_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_DENIED_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_DENIED_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_READER_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_READER_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_METADATA_ONLY_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_DATA_STORE_ONLY_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_CONNECTIONS_ONLY_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_TYPES_ONLY_SA_NAME" -n "$DCH_TENANT_ID" 2>/dev/null || true
    fi

    if [[ -z "${DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN:-}" ]]; then
        kubectl create sa "$PERSONA_GROUP_MEMBER_SA_NAME" -n "$DCH_GROUP_MEMBER_NAMESPACE" 2>/dev/null || true
    fi
}

# RBAC setup deletes each RoleBinding before creating it: roleRef is
# immutable, so kubectl apply fails when a rerun changes the role a binding
# references.

# apply_dch_role creates or updates a tenant Role granting <verbs> on DCH
# data plane <resources> (comma-separated), then binds it to <sa>. The Role and
# RoleBinding are both named <sa>-<purpose>.
# kubectl create role cannot be used: it rejects resources that are not served
# by the API server, and DCH resources exist only for SubjectAccessReview.
apply_dch_role() {
    local sa="$1" purpose="$2" resources="$3" verbs="$4"
    local name="${sa}-${purpose}"
    kubectl apply -f - >/dev/null <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ${name}
  namespace: ${DCH_TENANT_ID}
rules:
  - apiGroups: ["dataconnecthub.opendatahub.io"]
    resources: [${resources}]
    verbs: [${verbs}]
EOF
    kubectl delete rolebinding "$name" -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
    kubectl create rolebinding "$name" \
        -n "$DCH_TENANT_ID" \
        --role="$name" \
        --serviceaccount="${DCH_TENANT_ID}:${sa}" >/dev/null
}

# setup_persona_rbac grants each DCH_PERSONA_* service account the access its
# tests need. The denied persona is deliberately left without any binding.
# RoleBindings are named <persona SA>-<purpose>; a persona's own Role shares
# the name of the RoleBinding that grants it.
setup_persona_rbac() {
    if [[ -z "${DCH_PERSONA_SECRET_READER_AUTH_TOKEN:-}" ]]; then
        # The secret-reader SA holds the same API access as the e2e user
        # plus read access to the PG connector secret, so export tests can
        # cover both outcomes of the service-side SubjectAccessReview. The
        # plain e2e user deliberately lacks the secret read so the
        # service-side check denies its exports.
        kubectl delete rolebinding ${PERSONA_SECRET_READER_SA_NAME}-read-write -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_SECRET_READER_SA_NAME}-read-write \
            -n "$DCH_TENANT_ID" \
            --clusterrole=dch-read-write \
            --serviceaccount="${DCH_TENANT_ID}:${PERSONA_SECRET_READER_SA_NAME}" >/dev/null
        kubectl delete rolebinding ${PERSONA_SECRET_READER_SA_NAME}-secret-export -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_SECRET_READER_SA_NAME}-secret-export \
            -n "$DCH_TENANT_ID" \
            --clusterrole=dch-secret-export \
            --serviceaccount="${DCH_TENANT_ID}:${PERSONA_SECRET_READER_SA_NAME}" >/dev/null
        # Export tests export pg_flight_connection, whose credentials_ref is
        # $PG_SECRET. Granting only that secret makes a successful export
        # prove the service-side check targets credentials_ref, not another
        # secret such as the export target. resourceNames need not exist yet.
        kubectl create role ${PERSONA_SECRET_READER_SA_NAME}-secret-read \
            -n "$DCH_TENANT_ID" \
            --verb=get --resource=secrets \
            --resource-name="$PG_SECRET" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        kubectl delete rolebinding ${PERSONA_SECRET_READER_SA_NAME}-secret-read -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_SECRET_READER_SA_NAME}-secret-read \
            -n "$DCH_TENANT_ID" \
            --role=${PERSONA_SECRET_READER_SA_NAME}-secret-read \
            --serviceaccount="${DCH_TENANT_ID}:${PERSONA_SECRET_READER_SA_NAME}" >/dev/null
    fi

    # Permission matrix personas (tests/test_rbac.py): each holds a fixed slice
    # of the DCH data plane resources in the tenant namespace.
    if [[ -z "${DCH_PERSONA_READER_AUTH_TOKEN:-}" ]]; then
        kubectl delete rolebinding ${PERSONA_READER_SA_NAME}-read -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_READER_SA_NAME}-read \
            -n "$DCH_TENANT_ID" \
            --clusterrole=dch-read \
            --serviceaccount="${DCH_TENANT_ID}:${PERSONA_READER_SA_NAME}" >/dev/null
    fi

    # Connection metadata without data-store: Flight and binary download must be denied.
    if [[ -z "${DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN:-}" ]]; then
        apply_dch_role "$PERSONA_METADATA_ONLY_SA_NAME" metadata-read \
            "data-connections, data-connection-types" "get"
    fi

    # data-store without connection metadata: Flight allowed, REST listing denied.
    if [[ -z "${DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN:-}" ]]; then
        apply_dch_role "$PERSONA_DATA_STORE_ONLY_SA_NAME" data-store-read \
            "data-store" "get"
    fi

    # data-connections without data-connection-types: connection reads, creates,
    # readiness, and credential tests allowed; connection type access denied.
    if [[ -z "${DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN:-}" ]]; then
        apply_dch_role "$PERSONA_CONNECTIONS_ONLY_SA_NAME" connections-read-create \
            "data-connections" "get, create"
    fi

    # data-connection-types without data-connections: connection type reads and
    # creates allowed; connection access, readiness, and credential tests denied.
    if [[ -z "${DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN:-}" ]]; then
        apply_dch_role "$PERSONA_TYPES_ONLY_SA_NAME" types-read-create \
            "data-connection-types" "get, create"
    fi

    # Group-member persona: the secret-reader grants, bound to the group
    # system:serviceaccounts:$DCH_GROUP_MEMBER_NAMESPACE instead of the SA, so the
    # tests prove kube-rbac-proxy, Flight, and the REST service-side secret
    # check all honor group membership.
    if [[ -z "${DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN:-}" ]]; then
        local group="system:serviceaccounts:${DCH_GROUP_MEMBER_NAMESPACE}"
        kubectl delete rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-read-write -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-read-write \
            -n "$DCH_TENANT_ID" \
            --clusterrole=dch-read-write \
            --group="$group" >/dev/null
        kubectl delete rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-secret-export -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-secret-export \
            -n "$DCH_TENANT_ID" \
            --clusterrole=dch-secret-export \
            --group="$group" >/dev/null
        kubectl create role ${PERSONA_GROUP_MEMBER_SA_NAME}-secret-read \
            -n "$DCH_TENANT_ID" \
            --verb=get --resource=secrets \
            --resource-name="$PG_SECRET" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        kubectl delete rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-secret-read -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding ${PERSONA_GROUP_MEMBER_SA_NAME}-secret-read \
            -n "$DCH_TENANT_ID" \
            --role=${PERSONA_GROUP_MEMBER_SA_NAME}-secret-read \
            --group="$group" >/dev/null
    fi
}

setup_user_rbac() {
    if [[ -z "${DCH_AUTH_TOKEN:-}" ]]; then
        # The e2e user gets the same API access in the tenant and the neighbor
        # tenant, so tenancy tests can prove isolation comes from X-Tenant-Id
        # scoping rather than from a missing RoleBinding.
        local ns
        for ns in "$DCH_TENANT_ID" "$DCH_NEIGHBOR_TENANT_ID"; do
            # Allow the e2e test SA to call DCH REST/Flight APIs (Operations on connections & connection types)
            kubectl delete rolebinding ${E2E_SA_NAME}-read-write -n "$ns" --ignore-not-found >/dev/null
            kubectl create rolebinding ${E2E_SA_NAME}-read-write \
                -n "$ns" \
                --clusterrole=dch-read-write \
                --serviceaccount="${DCH_TENANT_ID}:${E2E_SA_NAME}" >/dev/null
            # Allow the e2e test SA call DCH REST API /connections/{id}/exports/secrets/{secret_name} (see kube-rbac-proxy)
            kubectl delete rolebinding ${E2E_SA_NAME}-secret-export -n "$ns" --ignore-not-found >/dev/null
            kubectl create rolebinding ${E2E_SA_NAME}-secret-export \
                -n "$ns" \
                --clusterrole=dch-secret-export \
                --serviceaccount="${DCH_TENANT_ID}:${E2E_SA_NAME}" >/dev/null
        done
    fi
}

# wait_for_tenant_bindings waits until the dc-controller has reconciled the
# dch-rest-service-secret-access RoleBinding into each labelled tenant
# namespace (setup_namespaces applies the tenant label the controller
# watches). REST tenant secret access for inline credentials, rollback,
# readiness, and export comes from this binding; the runner never creates it.
wait_for_tenant_bindings() {
    local ns subject subject_ns deadline
    for ns in "$DCH_TENANT_ID" "$DCH_NEIGHBOR_TENANT_ID"; do
        # kubectl wait fails fast while the RoleBinding does not exist yet,
        # so retry until the overall deadline instead of waiting once.
        deadline=$((SECONDS + 120))
        until kubectl wait --for=jsonpath='{.roleRef.name}'=dch-rest-service-secret-access \
                rolebinding/dch-rest-service-secret-access \
                -n "$ns" --timeout=10s >/dev/null 2>&1; do
            if (( SECONDS >= deadline )); then
                echo "ERROR: dc-controller did not reconcile dch-rest-service-secret-access into namespace '$ns' within 120s." >&2
                echo "       Check the namespace carries the dataconnecthub.opendatahub.io/tenant=true label" >&2
                echo "       and the deployed dc-controller includes the tenant-namespace controller." >&2
                exit 1
            fi
            sleep 2
        done
        subject=$(kubectl get rolebinding dch-rest-service-secret-access -n "$ns" \
            -o jsonpath='{range .subjects[*]}{.name}{"\n"}{end}')
        subject_ns=$(kubectl get rolebinding dch-rest-service-secret-access -n "$ns" \
            -o jsonpath='{range .subjects[*]}{.namespace}{"\n"}{end}')
        if [[ "$subject" != "$DCH_REST_SA" || "$subject_ns" != "$DCH_SERVICE_NAMESPACE" ]]; then
            echo "ERROR: tenant RoleBinding in '$ns' has unexpected subject ${subject_ns}/${subject}" >&2
            exit 1
        fi
    done
    echo "    REST secret access reconciled by dc-controller in tenant namespaces"
}

# setup_service_rbac grants the DCH service accounts access to tenant secrets.
# Flight read access is granted by the runner; REST secret access is granted
# by the dc-controller from the tenant label (see wait_for_tenant_bindings).
setup_service_rbac() {
    # Allow flight service SA to read K8s secret for datasource in tenant namespace
    local -a secret_names=()
    [[ "$E2E_PG_ENABLED" == "true" ]] && secret_names+=("--resource-name=$PG_SECRET")
    [[ "$E2E_S3_ENABLED" == "true" ]] && secret_names+=(
        "--resource-name=$S3_SECRET"
        "--resource-name=$S3_EMPTY_REGION_SECRET"
        "--resource-name=$S3_WRONG_REGION_SECRET"
    )
    [[ "$E2E_MILVUS_ENABLED" == "true" ]] && secret_names+=("--resource-name=$MILVUS_SECRET")
    [[ "$E2E_ES_BASIC_ENABLED" == "true" ]] && secret_names+=("--resource-name=$ES_BASIC_SECRET")
    [[ "$E2E_ES_APIKEY_ENABLED" == "true" ]] && secret_names+=("--resource-name=$ES_APIKEY_SECRET")
    [[ "$E2E_NEO4J_ENABLED" == "true" ]] && secret_names+=("--resource-name=$NEO4J_SECRET")
    [[ "$E2E_URI_ENABLED" == "true" ]] && secret_names+=("--resource-name=$URI_SECRET")

    if [[ ${#secret_names[@]} -gt 0 ]]; then
        kubectl create role dch-e2e-flight-service-secret-read \
            -n "$DCH_TENANT_ID" \
            --verb=get --resource=secrets \
            "${secret_names[@]}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null

        kubectl delete rolebinding dch-e2e-flight-service-secret-read -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding dch-e2e-flight-service-secret-read \
            -n "$DCH_TENANT_ID" \
            --role=dch-e2e-flight-service-secret-read \
            --serviceaccount="${DCH_SERVICE_NAMESPACE}:${DCH_FLIGHT_SA}" >/dev/null
    fi

    # Sample custom connector: grant its Flight service SA read access to the
    # sample credentials secret in the tenant namespace, mirroring the
    # user-guide RoleBinding step for custom connectors.
    if [[ "$E2E_SAMPLE_ENABLED" == "true" ]]; then
        local sample_sa="dch-${DCH_DCS_CR_NAME}-${SAMPLE_ENTRY_NAME}-sa"
        kubectl create role dch-e2e-sample-secret-read \
            -n "$DCH_TENANT_ID" \
            --verb=get --resource=secrets \
            --resource-name="$SAMPLE_SECRET" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null

        kubectl delete rolebinding dch-e2e-sample-secret-read -n "$DCH_TENANT_ID" --ignore-not-found >/dev/null
        kubectl create rolebinding dch-e2e-sample-secret-read \
            -n "$DCH_TENANT_ID" \
            --role=dch-e2e-sample-secret-read \
            --serviceaccount="${DCH_SERVICE_NAMESPACE}:${sample_sa}" >/dev/null
    fi

    # REST tenant secret access (inline credentials, rollback, readiness,
    # export) is reconciled by the dc-controller from the tenant label. The
    # neighbor tenant needs it too, so tenancy tests can create inline
    # credentials there and check the secret lands in the neighbor namespace.
    wait_for_tenant_bindings
}

# setup_global_namespace prepares the namespace that global namespace tests
# (tests/test_global_namespace.py) label as global. The tests run only when the
# platform Auth CR exists, because dc-controller enables global namespaces only
# when the Auth CRD is installed. The e2e user manages the namespace through
# its own dch-read-write RoleBinding, as administrators can grant to a group
# outside the Auth CR adminGroups, so the tests do not depend on adminGroups.
setup_global_namespace() {
    E2E_GLOBAL_NAMESPACE_ENABLED="false"
    if ! kubectl get auths.services.platform.opendatahub.io auth >/dev/null 2>&1; then
        return 0
    fi
    kubectl create namespace "$DCH_GLOBAL_NAMESPACE" 2>/dev/null || true
    if [[ -z "${DCH_AUTH_TOKEN:-}" ]]; then
        kubectl create rolebinding dch-e2e-global-writer \
            -n "$DCH_GLOBAL_NAMESPACE" \
            --clusterrole=dch-read-write \
            --serviceaccount="${DCH_TENANT_ID}:${E2E_SA_NAME}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    fi
    E2E_GLOBAL_NAMESPACE_ENABLED="true"
}

# -------------------------------------------------------------------
# Setup: credential secrets
# -------------------------------------------------------------------

setup_pg_secret() {
    E2E_PG_ENABLED="false"
    if [[ -n "${DCH_TENANT_PG_URL:-}" ]]; then
        PG_INTERNAL_URL="${DCH_TENANT_PG_URL}"
        local -a args=(--from-literal="URI=${PG_INTERNAL_URL}")

        [[ -n "${DCH_TENANT_PG_CA_CERT:-}" && -f "$DCH_TENANT_PG_CA_CERT" && -r "$DCH_TENANT_PG_CA_CERT" ]] || {
            echo "ERROR: PostgreSQL CA cert file not found or unreadable: ${DCH_TENANT_PG_CA_CERT:-}" >&2
            exit 1
        }
        args+=(--from-file="CA_CERT=${DCH_TENANT_PG_CA_CERT}")

        if [[ -n "${DCH_TENANT_PG_CLIENT_CERT:-}" || -n "${DCH_TENANT_PG_CLIENT_KEY:-}" ]]; then
            [[ -f "${DCH_TENANT_PG_CLIENT_CERT:-}" ]] || {
                echo "ERROR: PostgreSQL client certificate not found: ${DCH_TENANT_PG_CLIENT_CERT:-}" >&2
                exit 1
            }
            [[ -f "${DCH_TENANT_PG_CLIENT_KEY:-}" ]] || {
                echo "ERROR: PostgreSQL client key not found: ${DCH_TENANT_PG_CLIENT_KEY:-}" >&2
                exit 1
            }
            args+=(
                --from-file="CLIENT_CERT=${DCH_TENANT_PG_CLIENT_CERT}"
                --from-file="CLIENT_KEY=${DCH_TENANT_PG_CLIENT_KEY}"
            )
        fi

        kubectl create secret generic "$PG_SECRET" \
            -n "$DCH_TENANT_ID" \
            "${args[@]}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        E2E_PG_ENABLED="true"
    fi
}

setup_s3_secret() {
    E2E_S3_ENABLED="false"
    if [[ -n "${AWS_ACCESS_KEY_ID:-}" && -n "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        : "${AWS_S3_ENDPOINT:?AWS_S3_ENDPOINT is required when AWS credentials are set}"
        : "${AWS_DEFAULT_REGION:?AWS_DEFAULT_REGION is required when AWS credentials are set}"
        : "${AWS_S3_BUCKET:?AWS_S3_BUCKET is required when AWS credentials are set}"
        # Trimmed as the connector trims it, so the region comparisons below
        # and in the tests see the region it signs for. Case is kept: stores
        # other than AWS name their own regions, such as RegionOne.
        AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION#"${AWS_DEFAULT_REGION%%[![:space:]]*}"}"
        AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION%"${AWS_DEFAULT_REGION##*[![:space:]]}"}"
        [[ -n "$AWS_DEFAULT_REGION" ]] || {
            echo "ERROR: AWS_DEFAULT_REGION is blank" >&2
            exit 1
        }

        local -a args=(
            --from-literal="AWS_S3_ENDPOINT=${AWS_S3_ENDPOINT}"
            --from-literal="AWS_S3_BUCKET=${AWS_S3_BUCKET}"
            --from-literal="AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}"
            --from-literal="AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}"
        )

        if [[ -n "${AWS_S3_CA_CERT:-}" ]]; then
            [[ -f "$AWS_S3_CA_CERT" ]] || {
                echo "ERROR: S3 CA cert file not found: $AWS_S3_CA_CERT" >&2
                exit 1
            }
            args+=(--from-file="AWS_S3_CA_CERT=${AWS_S3_CA_CERT}")
        fi

        # The region variants back the region tests in test_flight_s3_binary.py.
        # Flight reads tenant secrets only by name, so tests cannot create them inline.
        local wrong_region="eu-west-1"
        [[ "$AWS_DEFAULT_REGION" == "$wrong_region" ]] && wrong_region="us-west-2"
        local name region
        for name in "$S3_SECRET" "$S3_EMPTY_REGION_SECRET" "$S3_WRONG_REGION_SECRET"; do
            case "$name" in
                "$S3_EMPTY_REGION_SECRET") region="" ;;
                "$S3_WRONG_REGION_SECRET") region="$wrong_region" ;;
                *) region="$AWS_DEFAULT_REGION" ;;
            esac
            kubectl create secret generic "$name" \
                -n "$DCH_TENANT_ID" \
                "${args[@]}" \
                --from-literal="AWS_DEFAULT_REGION=${region}" \
                --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        done
        E2E_S3_ENABLED="true"
    fi
}

setup_milvus_secret() {
    E2E_MILVUS_ENABLED="false"
    if [[ "$E2E_FIPS_MILVUS_ENABLED" == "true" ]]; then
        [[ -n "${DCH_TENANT_MILVUS_URI:-}" ]] || {
            echo "ERROR: E2E_FIPS_MILVUS_ENABLED=true requires DCH_TENANT_MILVUS_URI" >&2
            exit 1
        }
        [[ "$DCH_TENANT_MILVUS_URI" == https://* ]] || {
            echo "ERROR: E2E_FIPS_MILVUS_ENABLED=true requires an HTTPS DCH_TENANT_MILVUS_URI" >&2
            exit 1
        }
        [[ -n "${DCH_TENANT_MILVUS_CA_CERT:-}" ]] || {
            echo "ERROR: E2E_FIPS_MILVUS_ENABLED=true requires DCH_TENANT_MILVUS_CA_CERT" >&2
            exit 1
        }
    fi
    if [[ -n "${DCH_TENANT_MILVUS_URI:-}" ]]; then
        local -a args=(
            --from-literal="URI=${DCH_TENANT_MILVUS_URI}"
        )
        [[ -n "${DCH_TENANT_MILVUS_TOKEN:-}" ]] && args+=(--from-literal="TOKEN=${DCH_TENANT_MILVUS_TOKEN}")
        [[ -n "${DCH_TENANT_MILVUS_DATABASE:-}" ]] && args+=(--from-literal="DATABASE=${DCH_TENANT_MILVUS_DATABASE}")
        if [[ -n "${DCH_TENANT_MILVUS_CA_CERT:-}" ]]; then
            [[ -f "$DCH_TENANT_MILVUS_CA_CERT" ]] || {
                echo "ERROR: Milvus CA cert file not found: $DCH_TENANT_MILVUS_CA_CERT" >&2
                exit 1
            }
            args+=(--from-file="CA_CERT=${DCH_TENANT_MILVUS_CA_CERT}")
        fi
        kubectl create secret generic "$MILVUS_SECRET" \
            -n "$DCH_TENANT_ID" \
            "${args[@]}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        E2E_MILVUS_ENABLED="true"
    fi
}

setup_es_basic_secret() {
    E2E_ES_BASIC_ENABLED="false"
    if [[ -n "${DCH_TENANT_ES_URI:-}" ]]; then
        local -a args=(--from-literal="URI=${DCH_TENANT_ES_URI}")
        [[ -n "${DCH_TENANT_ES_USERNAME:-}" ]] && args+=(--from-literal="USERNAME=${DCH_TENANT_ES_USERNAME}")
        [[ -n "${DCH_TENANT_ES_PASSWORD:-}" ]] && args+=(--from-literal="PASSWORD=${DCH_TENANT_ES_PASSWORD}")

        local ca_cert_path="${DCH_TENANT_ES_CA_CERT:-}"
        if [[ -n "$ca_cert_path" ]]; then
            [[ -f "$ca_cert_path" ]] || {
                echo "ERROR: Elasticsearch CA cert file not found: $ca_cert_path" >&2
                exit 1
            }
            args+=(--from-file="CA_CERT=${ca_cert_path}")
        fi

        kubectl create secret generic "$ES_BASIC_SECRET" \
            -n "$DCH_TENANT_ID" \
            "${args[@]}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        E2E_ES_BASIC_ENABLED="true"
    fi
}

setup_es_apikey_secret() {
    E2E_ES_APIKEY_ENABLED="false"
    [[ "$E2E_ES_BASIC_ENABLED" == "true" ]] || return 0
    [[ -n "${DCH_TENANT_ES_USERNAME:-}" && -n "${DCH_TENANT_ES_PASSWORD:-}" ]] || return 0

    # API key creation requires access to an Elasticsearch pod.
    local es_namespace="$DCH_TENANT_ES_NAMESPACE"
    local es_pod
    es_pod=$(kubectl get pods -n "$es_namespace" -l app=elasticsearch-master \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null) || return 0
    [[ -n "$es_pod" ]] || return 0

    local es_scheme="${DCH_TENANT_ES_URI%%:*}"
    local api_key_json
    api_key_json=$(kubectl exec "$es_pod" -n "$es_namespace" -- \
        curl -ksf -u "${DCH_TENANT_ES_USERNAME}:${DCH_TENANT_ES_PASSWORD}" \
        -X POST "${es_scheme}://localhost:9200/_security/api_key" \
        -H "Content-Type: application/json" \
        -d '{"name":"dch-e2e-key"}' 2>/dev/null) || return 0

    local encoded_api_key
    encoded_api_key=$(echo "$api_key_json" | python3 -c "import sys,json; print(json.load(sys.stdin)['encoded'])" 2>/dev/null) || return 0

    local -a args=(
        --from-literal="URI=${DCH_TENANT_ES_URI}"
        --from-literal="API_KEY=${encoded_api_key}"
    )
    local ca_cert_path="${DCH_TENANT_ES_CA_CERT:-}"
    if [[ -n "$ca_cert_path" ]]; then
        [[ -f "$ca_cert_path" ]] || {
            echo "ERROR: Elasticsearch CA cert file not found: $ca_cert_path" >&2
            exit 1
        }
        args+=(--from-file="CA_CERT=${ca_cert_path}")
    fi

    kubectl create secret generic "$ES_APIKEY_SECRET" \
        -n "$DCH_TENANT_ID" \
        "${args[@]}" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    E2E_ES_APIKEY_ENABLED="true"
}

setup_neo4j_secret() {
    E2E_NEO4J_ENABLED="false"
    if [[ -n "${DCH_TENANT_NEO4J_URI:-}" ]]; then
        local -a args=(
            --from-literal="URI=${DCH_TENANT_NEO4J_URI}"
            --from-literal="USERNAME=${DCH_TENANT_NEO4J_USERNAME}"
            --from-literal="PASSWORD=${DCH_TENANT_NEO4J_PASSWORD}"
        )
        [[ -n "${DCH_TENANT_NEO4J_DATABASE:-}" ]] && args+=(--from-literal="DATABASE=${DCH_TENANT_NEO4J_DATABASE}")
        if [[ -n "${DCH_TENANT_NEO4J_CA_CERT:-}" ]]; then
            args+=(--from-file="CA_CERT=${DCH_TENANT_NEO4J_CA_CERT}")
        fi
        kubectl create secret generic "$NEO4J_SECRET" \
            -n "$DCH_TENANT_ID" \
            "${args[@]}" \
            --dry-run=client -o yaml | kubectl apply -f - >/dev/null
        E2E_NEO4J_ENABLED="true"
    fi
}

setup_uri_server_and_secret() {
    E2E_URI_ENABLED="false"
    [[ "$DCH_TENANT_URI_DEPLOY_SERVER" == "true" ]] || return 0

    PYTHON="$VENV_PYTHON" bash "$SCRIPT_DIR/scripts/seed-uri-data.sh" \
        -n "$DCH_TENANT_ID" -r "$URI_SERVER_NAME"

    local uri_ca_cert
    uri_ca_cert=$(mktemp)
    if ! kubectl get secret "${URI_SERVER_NAME}-tls-ca" -n "$DCH_TENANT_ID" \
        -o jsonpath='{.data.ca\.crt}' | base64 -d > "$uri_ca_cert" 2>/dev/null ||
        [[ ! -s "$uri_ca_cert" ]]; then
        rm -f "$uri_ca_cert"
        echo "ERROR: URI server TLS CA was not found after installation" >&2
        exit 1
    fi

    local uri="https://${URI_SERVER_NAME}.${DCH_TENANT_ID}.svc:8443"
    local -a args=(
        --from-literal="URI=${uri}"
        --from-file="CA_CERT=${uri_ca_cert}"
    )

    kubectl create secret generic "$URI_SECRET" \
        -n "$DCH_TENANT_ID" \
        "${args[@]}" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    rm -f "$uri_ca_cert"
    E2E_URI_ENABLED="true"
}

configure_uri_policy() {
    [[ "$E2E_URI_ENABLED" == "true" ]] || return 0

    local uri="https://${URI_SERVER_NAME}.${DCH_TENANT_ID}.svc:8443"
    local cr_name="${DCH_DCS_CR_NAME:-}"
    if [[ -z "$cr_name" ]]; then
        cr_name=$(kubectl get dataconnectservices.dataconnecthub.opendatahub.io \
            -n "$DCH_SERVICE_NAMESPACE" \
            -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' \
            2>/dev/null | sed -n '1p') || true
    fi
    [[ -n "$cr_name" ]] || {
        echo "ERROR: no DataConnectService found in '$DCH_SERVICE_NAMESPACE'" >&2
        exit 1
    }
    echo "Configuring URI connector to allow only ${uri}"
    local patch
    patch=$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${cr_name}" \
        -n "$DCH_SERVICE_NAMESPACE" -o json |
        "$VENV_PYTHON" -c '
import json
import sys

resource = json.load(sys.stdin)
flight_service = resource.setdefault("spec", {}).setdefault("flightService", {})
connectors = flight_service.setdefault("connectors", [])
for connector in connectors:
    if connector.get("name") == "uri":
        connector["enabled"] = True
        connector["allowedOrigins"] = [sys.argv[1]]
        connector["allowAllOrigins"] = False
        break
else:
    connectors.append({
        "name": "uri",
        "enabled": True,
        "allowedOrigins": [sys.argv[1]],
        "allowAllOrigins": False,
    })

print(json.dumps({"spec": {"flightService": {"connectors": connectors}}}, separators=(",", ":")))
' "$uri")
    kubectl patch "dataconnectservices.dataconnecthub.opendatahub.io/${cr_name}" \
        -n "$DCH_SERVICE_NAMESPACE" \
        --type=merge \
        -p "$patch" \
        >/dev/null

    local generation observed_generation flight_deployment
    generation=$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${cr_name}" \
        -n "$DCH_SERVICE_NAMESPACE" -o jsonpath='{.metadata.generation}')
    for _ in {1..150}; do
        observed_generation=$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${cr_name}" \
            -n "$DCH_SERVICE_NAMESPACE" -o jsonpath='{.status.observedGeneration}' 2>/dev/null || true)
        [[ "$observed_generation" == "$generation" ]] && break
        sleep 2
    done
    if [[ "$observed_generation" != "$generation" ]]; then
        echo "ERROR: DataConnectService ${cr_name} did not observe generation ${generation}" >&2
        exit 1
    fi

    if [[ -n "${DCH_FLIGHT_SERVICE_NAME:-}" ]]; then
        flight_deployment=$(kubectl get service "$DCH_FLIGHT_SERVICE_NAME" \
            -n "$DCH_SERVICE_NAMESPACE" -o jsonpath='{.metadata.name}' 2>/dev/null) || true
    else
        flight_deployment=$(kubectl get service -n "$DCH_SERVICE_NAMESPACE" \
            -l app.kubernetes.io/name=flight-service \
            -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' \
            2>/dev/null | sed -n '1p') || true
    fi
    [[ -n "$flight_deployment" ]] || {
        echo "ERROR: no Flight Service Deployment found in '$DCH_SERVICE_NAMESPACE'" >&2
        exit 1
    }
    if [[ "$DCH_E2E_ROLLOUT_RECREATE" == "true" ]]; then
        kubectl patch deployment "$flight_deployment" \
            -n "$DCH_SERVICE_NAMESPACE" \
            --type=merge \
            -p '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}' \
            >/dev/null
    fi
    if ! kubectl rollout status "deployment/${flight_deployment}" \
        -n "$DCH_SERVICE_NAMESPACE" --timeout=5m; then
        echo "ERROR: Flight deployment ${flight_deployment} did not roll out after URI policy update" >&2
        kubectl get deployment "$flight_deployment" -n "$DCH_SERVICE_NAMESPACE" -o wide >&2 || true
        kubectl get pods -n "$DCH_SERVICE_NAMESPACE" \
            -l app.kubernetes.io/part-of=data-connect-hub -o wide >&2 || true
        exit 1
    fi
}

# -------------------------------------------------------------------
# Setup: seed test data
# -------------------------------------------------------------------

seed_pg_data() {
    [[ "$E2E_PG_ENABLED" == "true" ]] || return 0
    local -a args=(-u "$PG_INTERNAL_URL" -n "$DCH_TENANT_ID")
    [[ -n "${DCH_TENANT_PG_CA_CERT:-}" ]] && args+=(-c "$DCH_TENANT_PG_CA_CERT")
    [[ -n "${DCH_TENANT_PG_CLIENT_CERT:-}" ]] && args+=(-s "$DCH_TENANT_PG_CLIENT_CERT")
    [[ -n "${DCH_TENANT_PG_CLIENT_KEY:-}" ]] && args+=(-k "$DCH_TENANT_PG_CLIENT_KEY")
    bash "$(dirname "$0")/scripts/seed-postgresql-data.sh" "${args[@]}"
}

seed_s3_data() {
    [[ "$E2E_S3_ENABLED" == "true" ]] || return 0
    [[ "${DCH_S3_SEED_DATASET:-}" == "true" ]] || return 0

    local -a args=(
        -e "$AWS_S3_ENDPOINT"
        -n "$DCH_TENANT_ID"
        -b "$AWS_S3_BUCKET"
        -A "$AWS_ACCESS_KEY_ID"
        -S "$AWS_SECRET_ACCESS_KEY"
    )
    [[ -n "${AWS_S3_CA_CERT:-}" ]] && args+=(-c "$AWS_S3_CA_CERT")
    [[ -n "${DCH_S3_SEED_IMAGE:-}" ]] && args+=(-i "$DCH_S3_SEED_IMAGE")

    PYTHON="$VENV_PYTHON" bash "$(dirname "$0")/scripts/seed-s3-data.sh" "${args[@]}"
}

seed_milvus_data() {
    [[ "$E2E_MILVUS_ENABLED" == "true" ]] || return 0
    local milvus_uri="${DCH_TENANT_MILVUS_URI:-}"
    local -a args=(-e "$milvus_uri" -n "$DCH_TENANT_ID")
    [[ -n "${DCH_TENANT_MILVUS_CA_CERT:-}" ]] && args+=(-c "$DCH_TENANT_MILVUS_CA_CERT")
    bash "$(dirname "$0")/scripts/seed-milvus-data.sh" "${args[@]}"
}

seed_neo4j_data() {
    [[ "$E2E_NEO4J_ENABLED" == "true" ]] || return 0
    [[ -n "${DCH_TENANT_NEO4J_ADMIN_PASSWORD:-}" ]] || {
        echo "ERROR: set DCH_TENANT_NEO4J_ADMIN_PASSWORD in $CONFIG_FILE to seed Neo4j" >&2
        exit 1
    }
    local -a args=(
        -u "$DCH_TENANT_NEO4J_URI"
        -n "$DCH_TENANT_ID"
        -a "$DCH_TENANT_NEO4J_ADMIN_PASSWORD"
        --user "$DCH_TENANT_NEO4J_USERNAME"
        --pass "$DCH_TENANT_NEO4J_PASSWORD"
    )
    [[ -n "${DCH_TENANT_NEO4J_CA_CERT:-}" ]] && args+=(--ca-cert "$DCH_TENANT_NEO4J_CA_CERT")

    bash "$(dirname "$0")/scripts/seed-neo4j-data.sh" "${args[@]}"
}

seed_es_data() {
    [[ "$E2E_ES_BASIC_ENABLED" == "true" ]] || return 0
    local -a args=(-e "$DCH_TENANT_ES_URI" -n "$DCH_TENANT_ID")
    [[ -n "${DCH_TENANT_ES_PASSWORD:-}" ]] && args+=(-p "$DCH_TENANT_ES_PASSWORD")
    bash "$(dirname "$0")/scripts/seed-elasticsearch-data.sh" "${args[@]}"
}

# -------------------------------------------------------------------
# Setup: generate auth tokens
# -------------------------------------------------------------------

generate_tokens() {
    local -a token_args=(--duration=4h)
    # DCH_TOKEN_AUDIENCE is a comma-separated list; each entry becomes one --audience.
    local audiences="${DCH_TOKEN_AUDIENCE:-}" audience
    for audience in ${audiences//,/ }; do
        token_args+=(--audience="$audience")
    done

    if [[ -z "${DCH_AUTH_TOKEN:-}" ]]; then
        DCH_AUTH_TOKEN=$(kubectl create token "$E2E_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_SECRET_READER_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_SECRET_READER_AUTH_TOKEN=$(kubectl create token "$PERSONA_SECRET_READER_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_DENIED_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_DENIED_AUTH_TOKEN=$(kubectl create token "$PERSONA_DENIED_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_READER_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_READER_AUTH_TOKEN=$(kubectl create token "$PERSONA_READER_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN=$(kubectl create token "$PERSONA_METADATA_ONLY_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN=$(kubectl create token "$PERSONA_DATA_STORE_ONLY_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN=$(kubectl create token "$PERSONA_CONNECTIONS_ONLY_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN=$(kubectl create token "$PERSONA_TYPES_ONLY_SA_NAME" -n "$DCH_TENANT_ID" "${token_args[@]}")
    fi
    if [[ -z "${DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN:-}" ]]; then
        DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN=$(kubectl create token "$PERSONA_GROUP_MEMBER_SA_NAME" -n "$DCH_GROUP_MEMBER_NAMESPACE" "${token_args[@]}")
    fi
}

# -------------------------------------------------------------------
# Setup: sample custom connector secret
# -------------------------------------------------------------------

# The sample connector deployment and its connection type are created by
# hack/ci/deploy-dch.sh through the DataConnectService CR. The runner only
# prepares the tenant credentials secret the connection references
# (mirroring the user-guide connection creation step).
setup_sample_secret() {
    E2E_SAMPLE_ENABLED="false"
    if [[ "$DCH_SAMPLE_CONNECTOR_ENABLED" != "true" ]]; then
        return 0
    fi
    kubectl create secret generic "$SAMPLE_SECRET" \
        -n "$DCH_TENANT_ID" \
        --from-literal="URI=sample://static-data" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    E2E_SAMPLE_ENABLED="true"
}

# -------------------------------------------------------------------
# Setup: write .env for pytest
# -------------------------------------------------------------------

write_env_file() {
    cat > "$ENV_FILE" <<EOF
DCH_GATEWAY_ENDPOINT=${DCH_GATEWAY_ENDPOINT}
DCH_SERVICE_NAMESPACE=${DCH_SERVICE_NAMESPACE}
DCH_TENANT_ID=${DCH_TENANT_ID}
DCH_NO_ACCESS_NAMESPACE=${DCH_NO_ACCESS_NAMESPACE}
DCH_NEIGHBOR_TENANT_ID=${DCH_NEIGHBOR_TENANT_ID}
DCH_AUTH_TOKEN=${DCH_AUTH_TOKEN}
DCH_PERSONA_SECRET_READER_AUTH_TOKEN=${DCH_PERSONA_SECRET_READER_AUTH_TOKEN}
DCH_PERSONA_DENIED_AUTH_TOKEN=${DCH_PERSONA_DENIED_AUTH_TOKEN}
DCH_PERSONA_READER_AUTH_TOKEN=${DCH_PERSONA_READER_AUTH_TOKEN}
DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN=${DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN}
DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN=${DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN}
DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN=${DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN}
DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN=${DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN}
DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN=${DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN}
DCH_INSECURE=${DCH_INSECURE}
DCH_GATEWAY_AUTH_REQUIRED=${DCH_GATEWAY_AUTH_REQUIRED}
DCH_AUDIT_ENABLED=${DCH_AUDIT_ENABLED:-true}
DCH_AUDIT_LOG_QUERIES=${DCH_AUDIT_LOG_QUERIES:-false}
DCH_REST_SA=${DCH_REST_SA}
DCH_FLIGHT_SA=${DCH_FLIGHT_SA}
EOF

    [[ "$E2E_GLOBAL_NAMESPACE_ENABLED" == "true" ]] && \
        echo "DCH_GLOBAL_NAMESPACE=${DCH_GLOBAL_NAMESPACE}" >> "$ENV_FILE"

    if [[ "$E2E_PG_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<EOF
DCH_PG_SECRET=${PG_SECRET}
DCH_TENANT_PG_URL=${DCH_TENANT_PG_URL}
EOF
        [[ -n "${DCH_TENANT_PG_CA_CERT:-}" ]] && \
            echo "DCH_TENANT_PG_CA_CERT=${DCH_TENANT_PG_CA_CERT}" >> "$ENV_FILE"
        [[ -n "${DCH_TENANT_PG_CLIENT_CERT:-}" ]] && \
            echo "DCH_TENANT_PG_CLIENT_CERT=${DCH_TENANT_PG_CLIENT_CERT}" >> "$ENV_FILE"
        [[ -n "${DCH_TENANT_PG_CLIENT_KEY:-}" ]] && \
            echo "DCH_TENANT_PG_CLIENT_KEY=${DCH_TENANT_PG_CLIENT_KEY}" >> "$ENV_FILE"
    fi

    [[ "${DCH_METRICS_FROM_POD:-}" == "true" ]] && \
        echo "DCH_METRICS_FROM_POD=true" >> "$ENV_FILE"

    [[ -n "${DCH_FLIGHT_METRICS_URL:-}" ]] && \
        echo "DCH_FLIGHT_METRICS_URL=${DCH_FLIGHT_METRICS_URL}" >> "$ENV_FILE"
    [[ -n "${DCH_REST_METRICS_URL:-}" ]] && \
        echo "DCH_REST_METRICS_URL=${DCH_REST_METRICS_URL}" >> "$ENV_FILE"

    [[ -n "${DCH_JAEGER_QUERY_URL:-}" ]] && \
        echo "DCH_JAEGER_QUERY_URL=${DCH_JAEGER_QUERY_URL}" >> "$ENV_FILE"

    if [[ "$E2E_S3_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<EOF
DCH_S3_SECRET=${S3_SECRET}
DCH_S3_EMPTY_REGION_SECRET=${S3_EMPTY_REGION_SECRET}
DCH_S3_WRONG_REGION_SECRET=${S3_WRONG_REGION_SECRET}
DCH_S3_CSV_QUERY=datasets/dch-e2e-prompts.csv
DCH_S3_PARQUET_QUERY=datasets/dch-e2e-prompts.parquet
DCH_S3_JSONL_QUERY=datasets/dch-e2e-prompts.jsonl
DCH_S3_JSON_QUERY=datasets/dch-e2e-prompts.json
DCH_S3_BINARY_PATH=datasets/dch-e2e-binary.bin
EOF
    fi

    if [[ "$E2E_MILVUS_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<'MILVUS_EOF'
DCH_MILVUS_SECRET=dch-e2e-milvus-creds
MILVUS_EOF
        [[ "$E2E_FIPS_MILVUS_ENABLED" == "true" ]] && \
            echo "DCH_FIPS_MILVUS_E2E=true" >> "$ENV_FILE"
    fi

    if [[ "$E2E_ES_BASIC_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<'ES_EOF'
DCH_ES_SECRET=dch-e2e-es-basic-creds
ES_EOF
    fi

    if [[ "$E2E_ES_APIKEY_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<'ES_APIKEY_EOF'
DCH_ES_APIKEY_SECRET=dch-e2e-es-apikey-creds
ES_APIKEY_EOF
    fi

    if [[ "$E2E_NEO4J_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<'NEO4J_EOF'
DCH_NEO4J_SECRET=dch-e2e-neo4j-creds
NEO4J_EOF
    fi

    if [[ "$E2E_URI_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<'URI_EOF'
DCH_URI_SECRET=dch-e2e-uri-creds
URI_EOF
    fi

    if [[ "$E2E_SAMPLE_ENABLED" == "true" ]]; then
        cat >> "$ENV_FILE" <<EOF
DCH_SAMPLE_CONNECTOR_ENABLED=true
DCH_SAMPLE_TYPE_NAME=sample
DCH_SAMPLE_PROVIDER=sample
DCH_SAMPLE_SECRET=${SAMPLE_SECRET}
EOF
    fi
}

# ===================================================================
# Main
# ===================================================================

echo "=== E2E Setup ==="

# 1. Install dependencies
VENV_DIR="$SCRIPT_DIR/.venv"
if [[ ! -d "$VENV_DIR" ]]; then
    python3 -m venv "$VENV_DIR"
fi
VENV_PYTHON="$VENV_DIR/bin/python3"
VENV_PYTEST="$VENV_DIR/bin/pytest"
if [[ ! -x "$VENV_PYTEST" ]]; then
    "$VENV_PYTHON" -m pip install --quiet \
        -e "$REPO_ROOT/sdk/python[flight]" \
        -e "$SCRIPT_DIR"
fi
echo "[1/11] Dependencies ready"

# 2. Verify cluster
kubectl cluster-info --request-timeout=10s >/dev/null 2>&1 || {
    echo "ERROR: cannot reach Kubernetes cluster" >&2; exit 1
}
if [[ -n "${DCH_FLIGHT_SERVICE_NAME:-}" ]]; then
    if ! flight_services=$(kubectl get svc "$DCH_FLIGHT_SERVICE_NAME" \
        -n "$DCH_SERVICE_NAMESPACE" -o name 2>/dev/null); then
        echo "ERROR: failed to query flight-service '$DCH_FLIGHT_SERVICE_NAME' in namespace '$DCH_SERVICE_NAMESPACE'" >&2
        exit 1
    fi
else
    if ! flight_services=$(kubectl get svc -n "$DCH_SERVICE_NAMESPACE" \
        -l app.kubernetes.io/name=flight-service -o name 2>/dev/null); then
        echo "ERROR: failed to query flight-service in namespace '$DCH_SERVICE_NAMESPACE'" >&2
        exit 1
    fi
fi
if [[ -z "$flight_services" ]]; then
    echo "ERROR: flight-service not found in namespace '$DCH_SERVICE_NAMESPACE'" >&2
    exit 1
fi
if ! rest_services=$(kubectl get svc -n "$DCH_SERVICE_NAMESPACE" \
    -l app.kubernetes.io/name=rest-service -o name 2>/dev/null); then
    echo "ERROR: failed to query rest-service in namespace '$DCH_SERVICE_NAMESPACE'" >&2
    exit 1
fi
if [[ -z "$rest_services" ]]; then
    echo "ERROR: rest-service not found in namespace '$DCH_SERVICE_NAMESPACE'" >&2
    exit 1
fi

# 3. K8s setup
setup_namespaces
echo "[2/11] Namespaces ready"

setup_user_accounts
echo "[3/11] Service accounts ready"

setup_user_rbac
setup_persona_rbac
setup_global_namespace
echo "[4/11] SA RBAC ready"
if [[ "$E2E_GLOBAL_NAMESPACE_ENABLED" == "true" ]]; then
    echo "       Global namespace $DCH_GLOBAL_NAMESPACE ready"
else
    echo "       Global namespace tests skipped (no platform Auth CR)"
fi

# 4. Credential secrets
setup_pg_secret
setup_s3_secret
setup_milvus_secret
setup_es_basic_secret
setup_es_apikey_secret
setup_neo4j_secret
setup_uri_server_and_secret
configure_uri_policy
setup_sample_secret
setup_service_rbac

SECRETS_MSG=""
[[ "$E2E_PG_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }PG"
[[ "$E2E_S3_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }S3"
[[ "$E2E_MILVUS_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }Milvus"
[[ "$E2E_ES_BASIC_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }Elasticsearch"
[[ "$E2E_NEO4J_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }Neo4j"
[[ "$E2E_URI_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }URI"
[[ "$E2E_SAMPLE_ENABLED" == "true" ]] && SECRETS_MSG="${SECRETS_MSG:+$SECRETS_MSG + }Sample"
echo "[5/11] ${SECRETS_MSG:-none} secrets + service RBAC ready"

# 5. Seed test data
seed_pg_data
if [[ "$E2E_PG_ENABLED" == "true" ]]; then
    echo "[6/11] PG test data seeded"
else
    echo "[6/11] PG seed skipped (DCH_TENANT_PG_URL not set)"
fi

seed_s3_data
if [[ "$E2E_S3_ENABLED" == "true" && "${DCH_S3_SEED_DATASET:-}" == "true" ]]; then
    echo "[7/11] S3 test data seeded"
else
    echo "[7/11] S3 seed skipped"
fi

seed_milvus_data
if [[ "$E2E_MILVUS_ENABLED" == "true" ]]; then
    echo "[8/11] Milvus test data seeded"
else
    echo "[8/11] Milvus seed skipped (DCH_TENANT_MILVUS_URI not set)"
fi

seed_es_data
if [[ "$E2E_ES_BASIC_ENABLED" == "true" ]]; then
    echo "[9/11] Elasticsearch test data seeded"
else
    echo "[9/11] Elasticsearch seed skipped (DCH_TENANT_ES_URI not set)"
fi

seed_neo4j_data
if [[ "$E2E_NEO4J_ENABLED" == "true" ]]; then
    echo "[10/11] Neo4j test data seeded"
else
    echo "[10/11] Neo4j seed skipped (DCH_TENANT_NEO4J_URI not set)"
fi

# 6. Auth tokens
generate_tokens
echo "[11/11] Auth tokens + .env ready"

# 7. Write .env
write_env_file

echo ""
echo "=== E2E Setup Complete ==="

# -------------------------------------------------------------------
# Run tests
# -------------------------------------------------------------------

echo ""
echo "=== Running E2E Tests ==="
cd "$SCRIPT_DIR"
exec "$VENV_PYTEST" tests/ -v "$@"
