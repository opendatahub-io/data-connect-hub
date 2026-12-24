#!/usr/bin/env bash
# Seed Elasticsearch with e2e test data via a Kubernetes pod.
#
# Internal helper: always invoked by run-e2e.sh with command-line flags.
#
# Usage:
#   e2e/scripts/seed-elasticsearch-data.sh -e <es-uri> -n <namespace> -p <password>

set -euo pipefail

ENDPOINT=""
PASSWORD=""
NAMESPACE=""
INDEX="dch_e2e_cities"
STREAM="${DCH_ES_SEED_STREAM:-false}"

usage() {
    echo "Usage: $0 -e <elasticsearch-uri> [-n namespace] [-p password]"
    exit 1
}

while getopts "e:n:p:h" opt; do
    case $opt in
        e) ENDPOINT="$OPTARG" ;;
        n) NAMESPACE="$OPTARG" ;;
        p) PASSWORD="$OPTARG" ;;
        h) usage ;;
        *) usage ;;
    esac
done

[[ -n "$ENDPOINT" ]] || { echo "error: Elasticsearch URI is required (-e)" >&2; exit 1; }

POD_NAME="dch-e2e-es-seed"

# Use OpenShift's namespace-assigned base UID when available; fall back to the
# image user's UID (curlimages/curl declares USER as a name (curl_user), which
# kubelet cannot verify against runAsNonRoot on clusters without SCC mutation
# (kind/containerd)).
RUN_AS_USER=$(kubectl get namespace "$NAMESPACE" \
    -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.uid-range}' 2>/dev/null \
    | cut -d/ -f1)
: "${RUN_AS_USER:=100}"

kubectl delete pod "$POD_NAME" -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true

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
      image: curlimages/curl:latest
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
        - name: ENDPOINT
          value: "${ENDPOINT}"
        - name: PASSWORD
          value: "${PASSWORD}"
        - name: INDEX
          value: "${INDEX}"
        - name: STREAM
          value: "${STREAM}"
      command:
        - /bin/sh
        - -ceu
        - |
$(cat <<'SEED' | sed 's/^/          /'
ES_URI="${ENDPOINT}"
PASSWORD="${PASSWORD}"
INDEX="${INDEX}"

AUTH=''
[ -n "${PASSWORD}" ] && AUTH="-u elastic:${PASSWORD}"

# Wait for Elasticsearch to be ready (-k to skip cert verification)
ready=0
for i in $(seq 1 60); do
  if curl -ksf ${AUTH} "${ES_URI}/_cluster/health" >/dev/null 2>&1; then
    ready=1; break
  fi
  echo "Waiting for Elasticsearch... (attempt ${i}/60)"
  sleep 2
done
[ "$ready" -eq 1 ] || { echo 'Elasticsearch not reachable' >&2; exit 1; }

# Delete existing test index
curl -ksf ${AUTH} -X DELETE "${ES_URI}/${INDEX}" >/dev/null 2>&1 || true

# Create index with mapping
curl -ksf ${AUTH} -X PUT "${ES_URI}/${INDEX}" \
  -H 'Content-Type: application/json' \
  -d '{
  "settings": {
    "number_of_shards": 1,
    "number_of_replicas": 0
  },
  "mappings": {
    "properties": {
      "name":       {"type": "keyword"},
      "country":    {"type": "keyword"},
      "population": {"type": "integer"},
      "location":   {"type": "geo_point"},
      "description":{"type": "text"}
    }
  }
}' || { echo 'Failed to create index' >&2; exit 1; }

# Bulk insert test data
curl -ksf ${AUTH} -X POST "${ES_URI}/${INDEX}/_bulk" \
  -H 'Content-Type: application/x-ndjson' \
  -d '
{"index":{"_id":"1"}}
{"name":"Tokyo","country":"Japan","population":13960000,"location":{"lat":35.6762,"lon":139.6503},"description":"Capital of Japan and the most populous metropolitan area in the world"}
{"index":{"_id":"2"}}
{"name":"London","country":"United Kingdom","population":8982000,"location":{"lat":51.5074,"lon":-0.1278},"description":"Capital of England and the United Kingdom"}
{"index":{"_id":"3"}}
{"name":"Paris","country":"France","population":2161000,"location":{"lat":48.8566,"lon":2.3522},"description":"Capital of France known for art culture and the Eiffel Tower"}
{"index":{"_id":"4"}}
{"name":"New York","country":"United States","population":8336000,"location":{"lat":40.7128,"lon":-74.0060},"description":"The most populous city in the United States"}
{"index":{"_id":"5"}}
{"name":"Berlin","country":"Germany","population":3645000,"location":{"lat":52.5200,"lon":13.4050},"description":"Capital and largest city of Germany"}
' || { echo 'Failed to insert test data' >&2; exit 1; }

# Refresh index to make data searchable immediately
curl -ksf ${AUTH} -X POST "${ES_URI}/${INDEX}/_refresh" >/dev/null

# About 128 MiB. Socket, gateway, and gRPC buffers between Flight and the client
# absorbed a 16 MiB index, so the stream finished instead of stalling. A local
# Kind run stalled only after about 44 MiB, so keep a wide margin.
if [ "${STREAM}" = "true" ]; then
  STREAM_INDEX=dch_e2e_stream
  curl -ksf ${AUTH} -X DELETE "${ES_URI}/${STREAM_INDEX}" >/dev/null 2>&1 || true
  curl -ksf ${AUTH} -X PUT "${ES_URI}/${STREAM_INDEX}" \
    -H 'Content-Type: application/json' \
    -d '{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0},
  "mappings": {"properties": {"n": {"type": "integer"}, "data": {"type": "keyword", "index": false, "doc_values": false}}}
}' >/dev/null || { echo 'Failed to create stream index' >&2; exit 1; }
  pad=$(printf '%16384s' '' | tr ' ' x)
  for chunk in $(seq 0 7); do
    : > /tmp/stream.ndjson
    for i in $(seq $((chunk * 1000 + 1)) $((chunk * 1000 + 1000))); do
      printf '{"index":{"_id":"%s"}}\n{"n":%s,"data":"%s"}\n' "$i" "$i" "$pad" >> /tmp/stream.ndjson
    done
    curl -ksf ${AUTH} -X POST "${ES_URI}/${STREAM_INDEX}/_bulk" \
      -H 'Content-Type: application/x-ndjson' \
      --data-binary @/tmp/stream.ndjson | grep -q '"errors":false' || { echo 'Failed to insert stream data' >&2; exit 1; }
  done
  curl -ksf ${AUTH} -X POST "${ES_URI}/${STREAM_INDEX}/_refresh" >/dev/null
fi

echo 'Elasticsearch seed data inserted successfully'
SEED
)
EOF

kubectl wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$POD_NAME" \
    -n "$NAMESPACE" --timeout=120s || {
    kubectl logs "$POD_NAME" -n "$NAMESPACE" --tail=20 || true
    echo "ERROR: seed pod '$POD_NAME' failed" >&2
    exit 1
}
# Leave the completed seed pod in place for inspection; the next run deletes
# and recreates it.
