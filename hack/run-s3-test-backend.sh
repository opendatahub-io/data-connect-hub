#!/usr/bin/env bash
# Run a local S3-compatible backend for the s3-connector live tests.
#
# SeaweedFS is configured with an identity, so it verifies SigV4 rather than
# accepting anonymous requests. That is the point of the exercise: the unit
# suite runs against stubs that do not check signatures, so only a backend
# that rejects bad ones can tell a correct signature from a well-formed one.
#
# Usage:
#   hack/run-s3-test-backend.sh up           # start and seed the backend
#   hack/run-s3-test-backend.sh run CMD...   # run CMD with the env set
#   hack/run-s3-test-backend.sh env          # print the exports
#   hack/run-s3-test-backend.sh down         # remove container and network
#
# For example:
#   hack/run-s3-test-backend.sh up
#   hack/run-s3-test-backend.sh run cargo test -p s3-connector \
#       --test live_s3_test -- --ignored

set -euo pipefail

RUNTIME="${CONTAINER_RUNTIME:-}"
if [[ -z "$RUNTIME" ]]; then
    RUNTIME=$(command -v podman || command -v docker || true)
fi
if [[ -z "$RUNTIME" ]]; then
    echo "error: podman or docker is required" >&2
    exit 1
fi

NETWORK=dch-s3-test
CONTAINER=dch-seaweed
PORT="${DCH_S3_TEST_PORT:-8333}"
BUCKET="${DCH_S3_TEST_BUCKET:-dch-test}"
ACCESS_KEY="${DCH_S3_TEST_ACCESS_KEY:-dchtestkey}"
SECRET_KEY="${DCH_S3_TEST_SECRET_KEY:-dchtestsecret123}"
SEAWEED_IMAGE="${SEAWEED_IMAGE:-docker.io/chrislusf/seaweedfs:3.99}"
AWSCLI_IMAGE="${AWSCLI_IMAGE:-docker.io/amazon/aws-cli:2.31.0}"
FIXTURES="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/libs/format-readers/testdata"

print_env() {
    echo "export DCH_S3_TEST_ENDPOINT=http://127.0.0.1:${PORT}"
    echo "export DCH_S3_TEST_BUCKET=${BUCKET}"
    echo "export DCH_S3_TEST_ACCESS_KEY=${ACCESS_KEY}"
    echo "export DCH_S3_TEST_SECRET_KEY=${SECRET_KEY}"
}

aws_cli() {
    "$RUNTIME" run --rm --network "$NETWORK" \
        -e AWS_ACCESS_KEY_ID="$ACCESS_KEY" \
        -e AWS_SECRET_ACCESS_KEY="$SECRET_KEY" \
        -e AWS_DEFAULT_REGION=us-east-1 \
        -v "${FIXTURES}:/fixtures:ro,Z" \
        --entrypoint sh "$AWSCLI_IMAGE" -c "$1"
}

case "${1:-up}" in
up)
    "$RUNTIME" network create "$NETWORK" >/dev/null 2>&1 || true

    if ! "$RUNTIME" ps --filter "name=^${CONTAINER}$" --format '{{.Names}}' | grep -q .; then
        # Written inside the container: a bind mount of a host temp file is
        # not visible to the podman VM on macOS.
        config=$(printf '%s' \
            "{\"identities\":[{\"name\":\"dch\",\"credentials\":[{\"accessKey\":\"${ACCESS_KEY}\",\"secretKey\":\"${SECRET_KEY}\"}],\"actions\":[\"Admin\",\"Read\",\"Write\",\"List\",\"Tagging\"]}]}" \
            | base64 | tr -d '\n')
        "$RUNTIME" run -d --rm --name "$CONTAINER" --network "$NETWORK" -p "${PORT}:8333" \
            --entrypoint sh "$SEAWEED_IMAGE" \
            -c "echo ${config} | base64 -d > /tmp/s3.json && exec weed server -s3 -s3.config=/tmp/s3.json -dir=/data" >/dev/null
    fi

    echo "waiting for the S3 endpoint..." >&2
    for _ in $(seq 60); do
        # 403 means it is up and demanding a signature, which is what we want.
        if [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:${PORT}/" || true)" == "403" ]]; then
            break
        fi
        sleep 1
    done

    aws_cli '
set -e
E="--endpoint-url http://'"${CONTAINER}"':8333"
aws $E s3 mb s3://'"${BUCKET}"' >/dev/null 2>&1 || true
for f in sample.csv sample.jsonl sample.json sample.parquet; do
  aws $E s3 cp /fixtures/$f s3://'"${BUCKET}"'/data/$f >/dev/null
done
printf "id,name\n1,alice\n" > "/tmp/a file (1).csv"
aws $E s3 cp "/tmp/a file (1).csv" "s3://'"${BUCKET}"'/data/a file (1).csv" >/dev/null
head -c 5000 /dev/urandom > /tmp/blob.bin
aws $E s3 cp /tmp/blob.bin s3://'"${BUCKET}"'/models/blob.bin >/dev/null
# One more than a single page, so listing has to follow a continuation token.
mkdir -p /tmp/pages
i=0; while [ $i -lt 1001 ]; do echo x > /tmp/pages/obj-$(printf %05d $i).csv; i=$((i+1)); done
aws $E s3 sync /tmp/pages s3://'"${BUCKET}"'/pages/ >/dev/null
' >&2

    echo "ready." >&2
    ;;
down)
    "$RUNTIME" rm -f "$CONTAINER" >/dev/null 2>&1 || true
    "$RUNTIME" network rm "$NETWORK" >/dev/null 2>&1 || true
    echo "removed" >&2
    ;;
run)
    shift
    if [[ $# -eq 0 ]]; then
        echo "usage: $0 run COMMAND [ARGS...]" >&2
        exit 1
    fi
    # Exported, then exec'd with the command as arguments, so no part of
    # this is re-parsed as shell.
    export DCH_S3_TEST_ENDPOINT="http://127.0.0.1:${PORT}"
    export DCH_S3_TEST_BUCKET="$BUCKET"
    export DCH_S3_TEST_ACCESS_KEY="$ACCESS_KEY"
    export DCH_S3_TEST_SECRET_KEY="$SECRET_KEY"
    exec "$@"
    ;;
env)
    print_env
    ;;
*)
    echo "usage: $0 {up|run|env|down}" >&2
    exit 1
    ;;
esac
