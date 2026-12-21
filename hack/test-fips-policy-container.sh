#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: $0 CONTAINER_ENGINE IMAGE SERVICE" >&2
  exit 2
fi

readonly CONTAINER_ENGINE="$1"
readonly IMAGE="$2"
readonly SERVICE="$3"
readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly OPENSSL_CONFIG="$ROOT_DIR/config/openssl/default-provider.cnf"
readonly CONTAINER_NAME="dch-fips-policy-${SERVICE}-$$"

if ! command -v "$CONTAINER_ENGINE" >/dev/null 2>&1; then
  echo "container engine not found: $CONTAINER_ENGINE" >&2
  exit 1
fi

output="$(mktemp)"
cleanup() {
  rm -f "$output"
  "$CONTAINER_ENGINE" rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

set +e
(
  exec "$CONTAINER_ENGINE" run \
    --rm \
    --name "$CONTAINER_NAME" \
    --volume "$OPENSSL_CONFIG:/tmp/default-provider.cnf:ro" \
    --env OPENSSL_CONF=/tmp/default-provider.cnf \
    --env DCH_REQUIRE_FIPS=1 \
    "$IMAGE"
) >"$output" 2>&1 &
pid=$!

for _ in {1..150}; do
  if ! kill -0 "$pid" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

if kill -0 "$pid" 2>/dev/null; then
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  status=124
else
  wait "$pid"
  status=$?
fi
set -e

if [[ "$status" -eq 0 ]]; then
  echo "test failed: $SERVICE UBI image started with non-FIPS OpenSSL and DCH_REQUIRE_FIPS=1" >&2
  cat "$output" >&2
  exit 1
fi

if [[ "$status" -eq 124 ]]; then
  echo "test failed: $SERVICE UBI image did not fail fast" >&2
  cat "$output" >&2
  exit 1
fi

if ! grep -Fqi "DCH_REQUIRE_FIPS is enabled but the rustls configuration does not report FIPS" "$output"; then
  echo "test failed: $SERVICE UBI image startup exit was not caused by FIPS enforcement" >&2
  cat "$output" >&2
  exit 1
fi

echo "$SERVICE UBI image correctly refused non-FIPS OpenSSL when DCH_REQUIRE_FIPS=1"
