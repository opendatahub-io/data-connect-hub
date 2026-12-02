#!/usr/bin/env bash
# Seed PostgreSQL with e2e test data via a Kubernetes pod.
#
# Internal helper: always invoked by run-e2e.sh with command-line flags.
#
# Usage:
#   e2e/scripts/seed-pg-data.sh -u <pg-url> -n <namespace> [-i pg-image]
#                                [-c <ca-cert-file>] [-s <client-cert-file>]
#                                [-k <client-key-file>]

set -euo pipefail

PG_URL=""
NAMESPACE=""
PG_IMAGE="docker.io/library/postgres:16"
CA_CERT_PATH=""     # Optional path to a CA certificate file. When PG_URL uses
                    # sslmode=verify-ca/verify-full, it is base64-encoded and made
                    # available inside the seed pod (decoded to a file, then exposed to
                    # libpq via PGSSLROOTCERT). If none is provided, we refuse rather
                    # than downgrade the URL to an unauthenticated one.
CLIENT_CERT_PATH="" # Optional client certificate for PostgreSQL cert auth.
CLIENT_KEY_PATH=""  # Optional client key for PostgreSQL cert auth.

usage() {
    echo "Usage: $0 -u <pg-url> -n <namespace> [-i pg-image] [-c <ca-cert-file>]" \
        "[-s <client-cert-file>] [-k <client-key-file>]" >&2
    exit 1
}

while [[ "$#" -gt 0 ]]; do
    case "$1" in
        -u)   shift; PG_URL=${1-} ;;
        -n)   shift; NAMESPACE=${1-} ;;
        -i)   shift; PG_IMAGE=${1-} ;;
        -c)   shift; CA_CERT_PATH=${1-} ;;
        -s)   shift; CLIENT_CERT_PATH=${1-} ;;
        -k)   shift; CLIENT_KEY_PATH=${1-} ;;
        -h|--help) usage ;;
        *) echo "ERROR: unknown option: $1" >&2; exit 1 ;;
    esac
    shift
done

[[ -n "$PG_URL" ]] || { echo "error: PostgreSQL URL is required (-u)" >&2; exit 1; }

# Preserve certificate verification. Do NOT downgrade sslmode=verify-ca/
# verify-full to sslmode=require. sslmode=require only encrypts the connection;
# it does not authenticate the PostgreSQL server (CWE-295), so an in-cluster
# MITM (compromised DNS/Service/route) could redirect the seed pod and replay its
# credentials. When PG_URL requests certificate verification, the CA certificate
# (-c) must be provided and exposed inside the pod via PGSSLROOTCERT; if none is
# provided, fail before starting the pod rather than weakening the connection.
SEED_URL="$PG_URL"
CA_B64=""
CLIENT_CERT_B64=""
CLIENT_KEY_B64=""
if [[ "${PG_URL}" =~ sslmode=verify-(ca|full) ]]; then
    if [[ -z "${CA_CERT_PATH}" || ! -f "${CA_CERT_PATH}" ]]; then
        echo "ERROR: $0: PG_URL uses sslmode=verify-ca/verify-full but no CA certificate " \
             "was provided with -c; refusing to weaken it to sslmode=require." >&2
        exit 1
    fi
    CA_B64="$(base64 -i "$CA_CERT_PATH" | tr -d '\n')"
fi

if [[ -n "$CLIENT_CERT_PATH" || -n "$CLIENT_KEY_PATH" ]]; then
    [[ -f "$CLIENT_CERT_PATH" ]] || {
        echo "ERROR: client certificate file not found: $CLIENT_CERT_PATH" >&2
        exit 1
    }
    [[ -f "$CLIENT_KEY_PATH" ]] || {
        echo "ERROR: client key file not found: $CLIENT_KEY_PATH" >&2
        exit 1
    }
    CLIENT_CERT_B64="$(base64 -i "$CLIENT_CERT_PATH" | tr -d '\n')"
    CLIENT_KEY_B64="$(base64 -i "$CLIENT_KEY_PATH" | tr -d '\n')"
fi

POD_NAME="dch-e2e-pg-seed"
CLIENT_KEY_SECRET_NAME=""
SEED_TMP=""

cleanup() {
    rm -f "$SEED_TMP"
    if [[ -n "$CLIENT_KEY_SECRET_NAME" ]]; then
        kubectl delete secret "$CLIENT_KEY_SECRET_NAME" \
            -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

# Proxy the CA env only when we actually have a CA to verify with, so
# sslmode=require URLs keep working unauthenticated (no PGSSLROOTCERT ->
# libpq honors sslmode).
CA_ENV_YAML=""
if [[ -n "${CA_B64:-}" ]]; then
    CA_ENV_YAML="        - name: E2E_PG_CA_B64
          value: \"${CA_B64}\"
        - name: PGSSLROOTCERT
          value: /tmp/postgresql-ca.crt"
fi

CLIENT_TLS_ENV_YAML=""
if [[ -n "${CLIENT_CERT_B64:-}" ]]; then
    CLIENT_TLS_ENV_YAML="        - name: E2E_PG_CLIENT_CERT_B64
          value: \"${CLIENT_CERT_B64}\"
        - name: E2E_PG_CLIENT_KEY_B64
          valueFrom:
            secretKeyRef:
              name: ${POD_NAME}-client-key
              key: encoded-key
        - name: PGSSLCERT
          value: /tmp/postgresql-client.crt
        - name: PGSSLKEY
          value: /tmp/postgresql-client.key"
fi

# Use OpenShift's namespace-assigned base UID when available; fall back to a
# non-root UID on non-OpenShift clusters where kubelet needs a numeric UID to
# verify runAsNonRoot.
RUN_AS_USER=$(kubectl get namespace "$NAMESPACE" \
    -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.uid-range}' 2>/dev/null \
    | cut -d/ -f1)
: "${RUN_AS_USER:=1001}"

# Stage the seed script in a temp file to avoid nested heredoc parsing issues
# on Bash 3.2 (macOS).
SEED_TMP="$(mktemp)"
cat > "$SEED_TMP" <<'SEED'
# Fail the pod on any unexpected error (commands in "if" conditions are
# exempt, which the optional pgvector probe below relies on).
set -e
if [ -n "${E2E_PG_CA_B64:-}" ]; then
    printf "%s" "$E2E_PG_CA_B64" | base64 -d > /tmp/postgresql-ca.crt
fi
if [ -n "${E2E_PG_CLIENT_CERT_B64:-}" ]; then
    printf "%s" "$E2E_PG_CLIENT_CERT_B64" | base64 -d > /tmp/postgresql-client.crt
    printf "%s" "$E2E_PG_CLIENT_KEY_B64" | base64 -d > /tmp/postgresql-client.key
    chmod 600 /tmp/postgresql-client.key
fi
psql "$PGURI" -v ON_ERROR_STOP=1 <<SQL
CREATE SCHEMA IF NOT EXISTS dch_e2e;
DROP TABLE IF EXISTS dch_e2e.cities;
CREATE TABLE dch_e2e.cities (
    id   SERIAL PRIMARY KEY,
    name TEXT    NOT NULL,
    country TEXT NOT NULL,
    population INTEGER NOT NULL
);
INSERT INTO dch_e2e.cities (name, country, population) VALUES
    ('Tokyo',  'Japan',          13960000),
    ('London', 'United Kingdom',  8982000),
    ('Paris',  'France',          2161000);
SQL

# Optional pgvector seed data. test_flight_pgvector.py skips when
# dch_e2e.embeddings is absent, so only warn when pgvector cannot be used.
#
# If pgvector is not installed, try to create it; it is not a trusted
# extension, so this needs a superuser (hack/install-postgresql.sh --pgvector
# pre-installs it). An unqualified CREATE EXTENSION installs into the current
# schema. It is skipped when pgvector is already installed, possibly in
# another schema, where IF NOT EXISTS would succeed without changing anything.
#
# Then seed only when vector, halfvec and sparsevec all resolve unqualified:
# halfvec and sparsevec need pgvector >= 0.7.0, and DCH connects with the
# same URI and user, so the e2e queries (type literals, the `<->` operator)
# see the same default search_path as this session.
version=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT extversion FROM pg_extension WHERE extname = 'vector'")
available=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT 1 FROM pg_available_extensions WHERE name = 'vector'")
if [ -z "$version" ] && [ -n "$available" ] &&
    psql "$PGURI" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS vector"; then
    version=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT extversion FROM pg_extension WHERE extname = 'vector'")
fi
# Drop unconditionally so a table seeded by an earlier run does not survive
# a skip below and make the test fixture run against unresolvable types.
psql "$PGURI" -v ON_ERROR_STOP=1 -c "DROP TABLE IF EXISTS dch_e2e.embeddings"
resolved=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT count(*) FROM unnest(ARRAY['vector', 'halfvec', 'sparsevec']) AS t(name) WHERE to_regtype(name) IS NOT NULL")
if [ "$resolved" = "3" ]; then
    psql "$PGURI" -v ON_ERROR_STOP=1 <<SQL
CREATE TABLE dch_e2e.embeddings (
    id               INTEGER PRIMARY KEY,
    content          TEXT NOT NULL,
    embedding        vector(3),
    half_embedding   halfvec(3),
    sparse_embedding sparsevec(5)
);
INSERT INTO dch_e2e.embeddings VALUES
    (1, 'cat',   '[0.1,0.2,0.3]', '[1,2,3]', '{1:1.5,3:2.5}/5'),
    (2, 'dog',   '[1,-2,3.5]',    '[4,5,6]', '{2:9}/5'),
    (3, 'empty', NULL,            NULL,      NULL);
SQL
elif [ -n "$version" ]; then
    echo "WARNING: pgvector ${version} is installed, but vector, halfvec and sparsevec do not all resolve" \
        "(requires pgvector >= 0.7.0 in a schema on search_path); skipping dch_e2e.embeddings seed" >&2
else
    echo "WARNING: pgvector extension unavailable or not installable; skipping dch_e2e.embeddings seed" >&2
fi
SEED

kubectl delete pod "$POD_NAME" -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true

if [[ -n "${CLIENT_KEY_B64:-}" ]]; then
    CLIENT_KEY_SECRET_NAME="${POD_NAME}-client-key"
    kubectl create secret generic "$CLIENT_KEY_SECRET_NAME" \
        -n "$NAMESPACE" \
        --from-literal="encoded-key=${CLIENT_KEY_B64}" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
fi

kubectl apply -n "$NAMESPACE" -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${POD_NAME}
spec:
  restartPolicy: Never
  # OpenShift namespaces enforce the PodSecurity "restricted" profile, which
  # rejects pods that do not set an explicit securityContext.
  securityContext:
    runAsNonRoot: true
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: seed
      image: ${PG_IMAGE}
      imagePullPolicy: IfNotPresent
      securityContext:
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
        runAsNonRoot: true
        runAsUser: ${RUN_AS_USER}
        seccompProfile:
          type: RuntimeDefault
      env:
        - name: PGURI
          value: "${SEED_URL}"
${CA_ENV_YAML}
${CLIENT_TLS_ENV_YAML}

      command:
        - /bin/sh
        - -c
        - |
$(sed 's/^/          /' "$SEED_TMP")
EOF

kubectl wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$POD_NAME" \
    -n "$NAMESPACE" --timeout=120s || {
    kubectl logs "$POD_NAME" -n "$NAMESPACE" --tail=20 || true
    echo "ERROR: seed pod '$POD_NAME' failed" >&2
    exit 1
}
# Leave the completed seed pod in place for inspection; the next run deletes
# and recreates it.
