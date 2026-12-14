#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 CONTAINER_ENGINE IMAGE" >&2
  exit 2
fi

readonly CONTAINER_ENGINE="$1"
readonly IMAGE="$2"
readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly OPENSSL_CONFIG="$ROOT_DIR/config/openssl/base-only.cnf"
readonly CONTAINER_NAME="dch-fips-negative-flight-$$"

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
    --volume "$OPENSSL_CONFIG:/tmp/base-only.cnf:ro" \
    --env OPENSSL_CONF=/tmp/base-only.cnf \
    --env DCH_REQUIRE_FIPS=0 \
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
  echo "test failed: UBI flight-service image started without usable OpenSSL crypto" >&2
  cat "$output" >&2
  exit 1
fi

if [[ "$status" -eq 124 ]]; then
  echo "test failed: UBI flight-service image did not fail fast" >&2
  cat "$output" >&2
  exit 1
fi

if ! grep -Fqi "incomplete algorithm set" "$output"; then
  echo "test failed: UBI image startup exit was not caused by crypto-provider initialization" >&2
  cat "$output" >&2
  exit 1
fi

echo "UBI flight-service image correctly refused to start with base-only OpenSSL and DCH_REQUIRE_FIPS=0"
