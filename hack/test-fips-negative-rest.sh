#!/usr/bin/env bash

set -euo pipefail

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly BINARY="${REST_SERVICE_BINARY:-$ROOT_DIR/target/release/rest-service}"
readonly OPENSSL_CONFIG="$ROOT_DIR/config/openssl/base-only.cnf"
readonly SECRET_CONFIG="${REST_SECRET_CONFIG:-/tmp/data-connect-hub/no-secret-config.toml}"

if [[ ! -x "$BINARY" ]]; then
  echo "rest-service binary not found at $BINARY" >&2
  echo "build it with: cargo build -p rest-service --release" >&2
  exit 1
fi

if [[ ! -f "$OPENSSL_CONFIG" ]]; then
  echo "OpenSSL negative-test configuration not found at $OPENSSL_CONFIG" >&2
  exit 1
fi

output="$(mktemp)"
service_config="$(mktemp)"
cleanup() {
  rm -f "$output"
  rm -f "$service_config"
}
trap cleanup EXIT

cat >"$service_config" <<'EOF'
[database]
url = "postgresql://fips_negative:fips_negative@127.0.0.1:1/fips_negative"

[server]
address = "127.0.0.1"
port = 18080

[global-connection-types]
tenant-id = "fips-negative-test"
EOF

(
  export OPENSSL_CONF="$OPENSSL_CONFIG"
  export DCH_REQUIRE_FIPS=0
  exec "$BINARY" \
    --config "$service_config" \
    --secret-config "$SECRET_CONFIG"
) >"$output" 2>&1 &
pid=$!

for _ in {1..100}; do
  if ! kill -0 "$pid" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

if kill -0 "$pid" 2>/dev/null; then
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  echo "test failed: rest-service remained running without usable OpenSSL crypto" >&2
  cat "$output" >&2
  exit 1
fi

set +e
wait "$pid"
status=$?
set -e

if [[ "$status" -eq 0 ]]; then
  echo "test failed: rest-service started without usable OpenSSL crypto" >&2
  cat "$output" >&2
  exit 1
fi

if ! grep -Fqi "incomplete algorithm set" "$output"; then
  echo "test failed: startup exit was not caused by crypto-provider initialization" >&2
  cat "$output" >&2
  exit 1
fi

echo "rest-service correctly refused to start with base-only OpenSSL and DCH_REQUIRE_FIPS=0"
