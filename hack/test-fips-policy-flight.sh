#!/usr/bin/env bash

set -euo pipefail

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly BINARY="${FLIGHT_SERVICE_BINARY:-$ROOT_DIR/target/release/flight-service}"
readonly OPENSSL_CONFIG="$ROOT_DIR/config/openssl/default-provider.cnf"
readonly SECRET_CONFIG="${FLIGHT_SECRET_CONFIG:-/tmp/data-connect-hub/no-secret-config.toml}"

if [[ ! -x "$BINARY" ]]; then
  echo "flight-service binary not found at $BINARY" >&2
  echo "build it with: cargo build -p flight-service --release" >&2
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
[server]
address = "127.0.0.1"
port = 15052

[database]
url = "postgresql://fips_policy:fips_policy@127.0.0.1:1/fips_policy"

[ingestion_cache_pools]
max_capacity = 50
ttl_secs = 30
idle_secs = 30

[global-connection-types]
tenant-ids = ["fips-policy-test"]
EOF

(
  export OPENSSL_CONF="$OPENSSL_CONFIG"
  export DCH_REQUIRE_FIPS=1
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
  echo "test failed: flight-service remained running with non-FIPS OpenSSL and DCH_REQUIRE_FIPS=1" >&2
  cat "$output" >&2
  exit 1
fi

set +e
wait "$pid"
status=$?
set -e

if [[ "$status" -eq 0 ]]; then
  echo "test failed: flight-service started with non-FIPS OpenSSL and DCH_REQUIRE_FIPS=1" >&2
  cat "$output" >&2
  exit 1
fi

if ! grep -Fqi "DCH_REQUIRE_FIPS is enabled but the rustls configuration does not report FIPS" "$output"; then
  echo "test failed: startup exit was not caused by FIPS enforcement" >&2
  cat "$output" >&2
  exit 1
fi

echo "flight-service correctly refused non-FIPS OpenSSL when DCH_REQUIRE_FIPS=1"
