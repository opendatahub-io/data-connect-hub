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

DROP TABLE IF EXISTS dch_e2e.type_samples;
DROP TABLE IF EXISTS dch_e2e.precision_samples;
DROP DOMAIN IF EXISTS dch_e2e.positive_int;
DROP DOMAIN IF EXISTS dch_e2e.short_text;
DROP DOMAIN IF EXISTS dch_e2e.int_list;
DROP DOMAIN IF EXISTS dch_e2e.ip_address;
DROP DOMAIN IF EXISTS dch_e2e.nested_jsonb;
DROP DOMAIN IF EXISTS dch_e2e.base_jsonb;
DROP DOMAIN IF EXISTS dch_e2e.nested_json;
DROP DOMAIN IF EXISTS dch_e2e.base_json;
DROP TYPE IF EXISTS dch_e2e.mood;
DROP TYPE IF EXISTS dch_e2e."INT4";
DROP TYPE IF EXISTS dch_e2e."FLOAT8";
CREATE TYPE dch_e2e.mood AS ENUM ('sad', 'ok', 'happy');
-- Enums named like built-in types, to check they are not decoded as one.
CREATE TYPE dch_e2e."INT4" AS ENUM ('ab');
CREATE TYPE dch_e2e."FLOAT8" AS ENUM ('ab');
CREATE DOMAIN dch_e2e.positive_int AS INTEGER CHECK (VALUE > 0);
CREATE DOMAIN dch_e2e.short_text AS VARCHAR(16);
CREATE DOMAIN dch_e2e.int_list AS INTEGER[];
CREATE DOMAIN dch_e2e.ip_address AS INET;
-- sqlx detects JSONB through only one domain level, so a nested domain needs its own case.
CREATE DOMAIN dch_e2e.base_jsonb AS JSONB;
CREATE DOMAIN dch_e2e.nested_jsonb AS dch_e2e.base_jsonb;
CREATE DOMAIN dch_e2e.base_json AS JSON;
CREATE DOMAIN dch_e2e.nested_json AS dch_e2e.base_json;
CREATE TABLE dch_e2e.type_samples (
    id       INTEGER PRIMARY KEY,
    mood     dch_e2e.mood,
    moods    dch_e2e.mood[],
    quantity dch_e2e.positive_int,
    label    dch_e2e.short_text,
    tags     TEXT[],
    duration INTERVAL,
    opens_at TIMETZ,
    docs     dch_e2e.nested_jsonb[],
    address  INET,
    scores   dch_e2e.int_list,
    ip       dch_e2e.ip_address
);
INSERT INTO dch_e2e.type_samples VALUES
    (1, 'happy', '{happy,sad}', 3, 'alpha', '{a,b}', '1 day 02:00:00', '09:30:00+02',
     ARRAY['{"a": 1}', '[1, 2]', NULL]::dch_e2e.nested_jsonb[], '192.168.0.1', '{1,NULL,3}', '10.0.0.1'),
    (2, NULL, '{}', NULL, NULL, NULL, NULL, NULL, '{}', NULL, NULL, NULL);

-- Stored JSON and NUMERIC values that only survive when read as PostgreSQL's
-- text: numbers beyond f64, duplicate JSON keys, scale, NaN and infinity.
CREATE TABLE dch_e2e.precision_samples (
    id      INTEGER PRIMARY KEY,
    amount  NUMERIC,
    amounts NUMERIC[],
    doc     JSON,
    docs    JSON[],
    bdoc    JSONB,
    bdocs   dch_e2e.nested_jsonb[]
);
INSERT INTO dch_e2e.precision_samples VALUES
    (1, '1.50', '{1.50,NaN,Infinity,-Infinity,NULL,1e30,1e-24}',
     '{"x": 1, "x": 2, "id": 123456789012345678901234567890}',
     ARRAY['{"x":1,"x":2}', '123456789012345678901234567890', NULL]::JSON[],
     '{"id": 123456789012345678901234567890, "f": 1.0000000000000000000001}',
     ARRAY['{"id": 123456789012345678901234567890}', NULL]::dch_e2e.nested_jsonb[]),
    (2, 'NaN', '{}', NULL, '{}', NULL, '{}'),
    (3, '-Infinity', NULL, NULL, NULL, NULL, NULL);

-- Stored dates and timestamps at the edges: infinity has no Arrow value, and
-- years past 262142 are outside chrono's range but valid in PostgreSQL.
DROP TABLE IF EXISTS dch_e2e.temporal_samples;
DROP DOMAIN IF EXISTS dch_e2e.event_date;
CREATE DOMAIN dch_e2e.event_date AS DATE;
CREATE TABLE dch_e2e.temporal_samples (
    id      INTEGER PRIMARY KEY,
    d       DATE,
    ts      TIMESTAMP,
    tstz    TIMESTAMPTZ,
    dates   DATE[],
    event   dch_e2e.event_date,
    events  dch_e2e.event_date[]
);
INSERT INTO dch_e2e.temporal_samples VALUES
    (1, '2026-08-17', '2026-08-17 12:34:56.123456', '2026-08-17 12:34:56.123456+00',
     '{2026-08-17,NULL}', '2026-08-17', '{2026-08-17}'),
    (2, '300000-01-01', '290000-06-30 23:59:59.999999', '290000-06-30 23:59:59.999999+00',
     '{300000-01-01,4713-01-01 BC}', '300000-01-01', '{300000-01-01}'),
    (3, 'infinity', 'infinity', 'infinity', '{2026-08-17,infinity}', 'infinity', '{infinity}'),
    (4, '-infinity', '-infinity', '-infinity', '{-infinity}', '-infinity', '{-infinity}'),
    (5, NULL, NULL, NULL, NULL, NULL, NULL);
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

# Optional citext seed data. test_flight_postgres_type_mapping.py skips the
# citext cases when dch_e2e.citext_samples is absent. citext is a trusted
# extension (PostgreSQL 13+), so a non-superuser with CREATE on the database
# can install it; otherwise the seed is skipped like pgvector above. An
# unqualified CREATE EXTENSION installs into the current schema, and DCH
# connects with the same URI and user, so the e2e queries see the same
# search_path as this session.
citext=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT to_regtype('citext') IS NOT NULL")
citext_available=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT 1 FROM pg_available_extensions WHERE name = 'citext'")
if [ "$citext" != "t" ] && [ -n "$citext_available" ] &&
    psql "$PGURI" -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS citext"; then
    citext=$(psql "$PGURI" -v ON_ERROR_STOP=1 -tA -c "SELECT to_regtype('citext') IS NOT NULL")
fi
# Drop unconditionally so a table seeded by an earlier run does not survive
# a skip below and make the test fixture run against unresolvable types.
psql "$PGURI" -v ON_ERROR_STOP=1 -c "DROP TABLE IF EXISTS dch_e2e.citext_samples"
if [ "$citext" = "t" ]; then
    psql "$PGURI" -v ON_ERROR_STOP=1 <<SQL
CREATE TABLE dch_e2e.citext_samples (
    id     INTEGER PRIMARY KEY,
    email  citext,
    emails citext[]
);
INSERT INTO dch_e2e.citext_samples VALUES
    (1, 'User@Example.COM', ARRAY['User@Example.COM', NULL, 'other@Example.com']::citext[]),
    (2, 'a@b.c', '{}'::citext[]),
    (3, NULL, NULL);
SQL
else
    echo "WARNING: citext extension unavailable or not installable; skipping dch_e2e.citext_samples seed" >&2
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
