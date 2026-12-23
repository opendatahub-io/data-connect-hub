#!/usr/bin/env bash
# Stage 2: Build images, load into kind, deploy DCH and tenant datasources.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/lib.sh"

CI_E2E_RUNTIME_BASE_IMAGE=registry.access.redhat.com/ubi9/ubi-minimal

# ===================================================================
# Build images
# ===================================================================

echo "=== Building images ==="

echo "--- Building flight-service ---"
docker build \
    --build-arg "RUNTIME_BASE_IMAGE=${CI_E2E_RUNTIME_BASE_IMAGE}" \
    -t "$CI_FLIGHT_IMAGE" -f "$CI_REPO_ROOT/services/flight/Containerfile.konflux" "$CI_REPO_ROOT"

echo "--- Building rest-service ---"
docker build \
    --build-arg "RUNTIME_BASE_IMAGE=${CI_E2E_RUNTIME_BASE_IMAGE}" \
    -t "$CI_REST_IMAGE" -f "$CI_REPO_ROOT/services/rest/Containerfile.konflux" "$CI_REPO_ROOT"

echo "--- Building dc-controller ---"
# Backup the manifests, then flip imagePullPolicy to IfNotPresent: images are
# kind-loaded, so Always would fail to pull. Restore the originals after the
# build (config/ is baked into the image) so the working tree stays clean —
# envtest (make test) renders config/ from disk and asserts the committed
# pull policies.
restore_manifests() {
    for service in flight-service rest-service; do
        manifest="$CI_REPO_ROOT/config/base/$service/deployment.yaml"
        if [[ -f "$manifest.ci-orig" ]]; then
            mv -f "$manifest.ci-orig" "$manifest"
        fi
    done
}
trap restore_manifests EXIT

cp "$CI_REPO_ROOT/config/base/flight-service/deployment.yaml" \
    "$CI_REPO_ROOT/config/base/flight-service/deployment.yaml.ci-orig"
cp "$CI_REPO_ROOT/config/base/rest-service/deployment.yaml" \
    "$CI_REPO_ROOT/config/base/rest-service/deployment.yaml.ci-orig"
sed -E -i 's/^([[:space:]]*imagePullPolicy:).*/\1 IfNotPresent/' \
    "$CI_REPO_ROOT/config/base/flight-service/deployment.yaml"
sed -E -i 's/^([[:space:]]*imagePullPolicy:).*/\1 IfNotPresent/' \
    "$CI_REPO_ROOT/config/base/rest-service/deployment.yaml"
docker build \
    --build-arg "RUNTIME_BASE_IMAGE=${CI_E2E_RUNTIME_BASE_IMAGE}" \
    -t "$CI_CONTROLLER_IMAGE" -f "$CI_REPO_ROOT/dc-controller/Containerfile.konflux" "$CI_REPO_ROOT"
restore_manifests

# ===================================================================
# Load images into kind
# ===================================================================

echo "=== Loading images into kind ==="
kind load docker-image "$CI_FLIGHT_IMAGE" --name "$CI_KIND_CLUSTER_NAME"
kind load docker-image "$CI_REST_IMAGE" --name "$CI_KIND_CLUSTER_NAME"
kind load docker-image "$CI_CONTROLLER_IMAGE" --name "$CI_KIND_CLUSTER_NAME"

echo "=== Pulling tracing images inside kind nodes ==="
# kind load docker-image fails for multi-arch registry images: it pipes
# `docker save` into `ctr images import --all-platforms`, which requires
# content for every platform in the index, but the host only pulled the
# local platform. Pulling inside the node lets its containerd resolve
# the index for the node platform itself. Pull on every node so the
# tracing pods can be scheduled anywhere.
for node in control-plane worker; do
    docker exec "${CI_KIND_CLUSTER_NAME}-${node}" \
        ctr --namespace=k8s.io images pull "$CI_OTEL_COLLECTOR_IMAGE"
    docker exec "${CI_KIND_CLUSTER_NAME}-${node}" \
        ctr --namespace=k8s.io images pull "$CI_JAEGER_IMAGE"
done

assert_deployment_image() {
    local deployment="$1"
    local namespace="$2"
    local container="$3"
    local expected_image="$4"
    local actual_image

    if ! actual_image="$(kubectl get deployment "$deployment" -n "$namespace" \
        -o "jsonpath={.spec.template.spec.containers[?(@.name=='${container}')].image}" 2>/dev/null)"; then
        echo "ERROR: failed to inspect image for deployment/${deployment} in namespace ${namespace}" >&2
        kubectl get deployment "$deployment" -n "$namespace" -o yaml 2>/dev/null || true
        return 1
    fi

    if [[ "$actual_image" != "$expected_image" ]]; then
        echo "ERROR: deployment/${deployment} container ${container} uses '${actual_image}', expected '${expected_image}'" >&2
        kubectl get deployment "$deployment" -n "$namespace" \
            -o 'jsonpath={range .spec.template.spec.containers[*]}{.name}{"="}{.image}{"\n"}{end}' \
            2>/dev/null || true
        return 1
    fi

    echo "Verified deployment/${deployment} container ${container} uses ${expected_image}"
}

# ===================================================================
# System PostgreSQL
# ===================================================================

echo "=== Deploying system PostgreSQL ==="

sys_pg_url="postgresql://${CI_SYS_PG_USER}@${CI_SYS_PG_HOST}:5432/${CI_SYS_PG_DATABASE}"

sys_pg_args=(-n "$CI_SVC_NAMESPACE" -r "$CI_SYS_PG_HOST" -u "$CI_SYS_PG_USER" -p "$CI_SYS_PG_PASSWORD" -d "$CI_SYS_PG_DATABASE" -t "180s")
if [[ "$CI_SSL_ENABLED" == "true" ]]; then
    sys_pg_args+=(--ssl --client-cert-auth)
    sys_pg_url="${sys_pg_url}?sslmode=verify-full&sslrootcert=/secrets/postgresql-ca.crt&sslcert=/secrets/postgresql-client.crt&sslkey=/secrets/postgresql-client.key"
fi
bash "$CI_REPO_ROOT/hack/install-postgresql.sh" "${sys_pg_args[@]}"

# dch-database-config secret
sys_pg_secret_args=()
if [[ "$CI_SSL_ENABLED" == "true" ]]; then
    kubectl get secret "${CI_SYS_PG_HOST}-tls" -n "$CI_SVC_NAMESPACE" \
        -o jsonpath='{.data.ca\.crt}' | base64 -d > "${CI_TEMP_DIR}/postgresql-ca.crt"
    kubectl get secret "${CI_SYS_PG_HOST}-client-tls" -n "$CI_SVC_NAMESPACE" \
        -o jsonpath='{.data.client\.crt}' | base64 -d > "${CI_TEMP_DIR}/postgresql-client.crt"
    kubectl get secret "${CI_SYS_PG_HOST}-client-tls" -n "$CI_SVC_NAMESPACE" \
        -o jsonpath='{.data.client\.key}' | base64 -d > "${CI_TEMP_DIR}/postgresql-client.key"
    sys_pg_secret_args+=(
        --from-file=postgresql-ca.crt="${CI_TEMP_DIR}/postgresql-ca.crt"
        --from-file=postgresql-client.crt="${CI_TEMP_DIR}/postgresql-client.crt"
        --from-file=postgresql-client.key="${CI_TEMP_DIR}/postgresql-client.key"
    )
fi

dch_secret_config_file="${CI_TEMP_DIR}/dch-secret-config.toml"
cat > "$dch_secret_config_file" <<EOF
[database]
url = "${sys_pg_url}"
EOF

kubectl create secret generic dch-database-config -n "$CI_SVC_NAMESPACE" \
    --from-file=secret-config.toml="$dch_secret_config_file" \
    "${sys_pg_secret_args[@]}" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
rm -f "$dch_secret_config_file"

# ===================================================================
# Service TLS secrets
# ===================================================================

echo "=== Creating service TLS secrets ==="

for svc in "$CI_REST_SERVICE_NAME" "$CI_FLIGHT_SERVICE_NAME"; do
    openssl req -x509 -nodes -newkey rsa:2048 \
        -keyout "${CI_TEMP_DIR}/${svc}-tls.key" \
        -out "${CI_TEMP_DIR}/${svc}-tls.crt" \
        -subj "/CN=${svc}.${CI_SVC_NAMESPACE}.svc" \
        -addext "basicConstraints=critical,CA:FALSE" \
        -addext "keyUsage=critical,digitalSignature,keyEncipherment" \
        -addext "extendedKeyUsage=serverAuth" \
        -addext "subjectAltName=DNS:${svc}.${CI_SVC_NAMESPACE}.svc,DNS:${svc}.${CI_SVC_NAMESPACE}.svc.cluster.local,DNS:${svc}" \
        -days 365 2>/dev/null

    tls_secret_name="${svc#dch-}-tls"
    kubectl create secret tls "$tls_secret_name" -n "$CI_SVC_NAMESPACE" \
        --cert="${CI_TEMP_DIR}/${svc}-tls.crt" \
        --key="${CI_TEMP_DIR}/${svc}-tls.key" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
done

# The sample connector's Flight deployment mounts its own TLS secret
# (<instance>-tls). Its certificate must be in the shared service-CA bundle
# before the REST service starts: REST verifies every Flight endpoint
# (registration, readiness) against that bundle, and its HTTP client loads
# the roots at startup.
sample_instance="${CI_DCS_CR_NAME}-${CI_SAMPLE_CONNECTOR_ENTRY}"
sample_service="dch-${sample_instance}"
sample_tls_secret="${sample_instance}-tls" # nosemgrep: generic-hardcoded-secret
if [[ "${CI_SAMPLE_CONNECTOR_ENABLED}" == "true" ]]; then
    openssl req -x509 -nodes -newkey rsa:2048 \
        -keyout "${CI_TEMP_DIR}/${sample_tls_secret}.key" \
        -out "${CI_TEMP_DIR}/${sample_tls_secret}.crt" \
        -subj "/CN=${sample_service}.${CI_SVC_NAMESPACE}.svc" \
        -addext "basicConstraints=critical,CA:FALSE" \
        -addext "keyUsage=critical,digitalSignature,keyEncipherment" \
        -addext "extendedKeyUsage=serverAuth" \
        -addext "subjectAltName=DNS:${sample_service}.${CI_SVC_NAMESPACE}.svc,DNS:${sample_service}.${CI_SVC_NAMESPACE}.svc.cluster.local,DNS:${sample_service}" \
        -days 365 2>/dev/null
    kubectl create secret tls "$sample_tls_secret" -n "$CI_SVC_NAMESPACE" \
        --cert="${CI_TEMP_DIR}/${sample_tls_secret}.crt" \
        --key="${CI_TEMP_DIR}/${sample_tls_secret}.key" \
        --dry-run=client -o yaml | kubectl apply -f - >/dev/null
fi

kubectl create configmap dch-rest-service-ca -n "$CI_CONTROLLER_NAMESPACE" \
    --from-file=service-ca.crt="${CI_TEMP_DIR}/${CI_REST_SERVICE_NAME}-tls.crt" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# Shared service-CA bundle ConfigMap (rest-to-flight and flight-to-rest TLS):
# the default Flight certificate plus the sample connector's when enabled.
service_ca_bundle="${CI_TEMP_DIR}/service-ca-bundle.crt"
cat "${CI_TEMP_DIR}/${CI_FLIGHT_SERVICE_NAME}-tls.crt" > "$service_ca_bundle"
if [[ "${CI_SAMPLE_CONNECTOR_ENABLED}" == "true" ]]; then
    cat "${CI_TEMP_DIR}/${sample_tls_secret}.crt" >> "$service_ca_bundle"
fi
kubectl create configmap dch-service-ca-bundle -n "$CI_SVC_NAMESPACE" \
    --from-file=service-ca.crt="$service_ca_bundle" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null

rm -f "${CI_TEMP_DIR}"/*-tls.key "${CI_TEMP_DIR}"/*-tls.crt "$service_ca_bundle"

# ===================================================================
# Tracing: OTEL Collector + Jaeger
# ===================================================================

echo "=== Deploying Jaeger ==="
kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jaeger
spec:
  replicas: 1
  selector:
    matchLabels:
      app: jaeger
  template:
    metadata:
      labels:
        app: jaeger
    spec:
      containers:
      - name: jaeger
        image: ${CI_JAEGER_IMAGE}
        imagePullPolicy: IfNotPresent
        ports:
        - containerPort: 4317
        - containerPort: 16686
---
apiVersion: v1
kind: Service
metadata:
  name: jaeger
spec:
  selector:
    app: jaeger
  ports:
  - name: otlp-grpc
    port: 4317
    targetPort: 4317
  - name: query
    port: 16686
    targetPort: 16686
EOF

echo "=== Deploying OTEL Collector ==="
kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<'OTELCFG'
apiVersion: v1
kind: ConfigMap
metadata:
  name: otel-collector-config
data:
  config.yaml: |
    receivers:
      otlp:
        protocols:
          grpc:
            endpoint: 0.0.0.0:4317
    exporters:
      otlp:
        endpoint: jaeger:4317
        tls:
          insecure: true
    service:
      pipelines:
        traces:
          receivers: [otlp]
          exporters: [otlp]
OTELCFG

kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: otel-collector
spec:
  replicas: 1
  selector:
    matchLabels:
      app: otel-collector
  template:
    metadata:
      labels:
        app: otel-collector
    spec:
      containers:
      - name: otel-collector
        image: ${CI_OTEL_COLLECTOR_IMAGE}
        imagePullPolicy: IfNotPresent
        args: ["--config=/etc/otel/config.yaml"]
        ports:
        - containerPort: 4317
        volumeMounts:
        - name: config
          mountPath: /etc/otel
      volumes:
      - name: config
        configMap:
          name: otel-collector-config
---
apiVersion: v1
kind: Service
metadata:
  name: otel-collector
spec:
  selector:
    app: otel-collector
  ports:
  - name: otlp-grpc
    port: 4317
    targetPort: 4317
EOF

kubectl rollout status deployment/jaeger -n "$CI_SVC_NAMESPACE" --timeout=120s
kubectl rollout status deployment/otel-collector -n "$CI_SVC_NAMESPACE" --timeout=120s

# ===================================================================
# Platform Auth CRD and CR
# ===================================================================

# On RHOAI the opendatahub-operator installs the Auth CRD and creates the
# "auth" CR before DCH. dc-controller enables global namespaces only when the
# CRD exists at startup, so both must be in place before it is installed.
# adminGroups names a group no e2e identity belongs to; the e2e user manages
# the global namespace through its own RoleBinding (see e2e/run-e2e.sh).
echo "=== Installing platform Auth CRD and CR ==="
kubectl apply -f "$CI_REPO_ROOT/dc-controller/internal/controller/testdata/crd/services.platform.opendatahub.io_auths.yaml"
kubectl wait --for=condition=Established crd/auths.services.platform.opendatahub.io --timeout=60s
kubectl apply -f - <<EOF
apiVersion: services.platform.opendatahub.io/v1alpha1
kind: Auth
metadata:
  name: auth
spec:
  adminGroups: ["dch-e2e-global-admins"]
  allowedGroups: ["system:authenticated"]
EOF

# ===================================================================
# dc-controller (Helm)
# ===================================================================

echo "=== Installing dc-controller ==="

controller_repo="${CI_CONTROLLER_IMAGE%:*}"
controller_tag="${CI_CONTROLLER_IMAGE##*:}"

helm upgrade --install dc-controller "$CI_REPO_ROOT/dc-controller/charts" \
    --namespace "$CI_CONTROLLER_NAMESPACE" \
    --set operandNamespace="$CI_SVC_NAMESPACE" \
    --set dataConnectService.enabled=false \
    --set controllerManager.image.pullPolicy=IfNotPresent \
    --set "controllerManager.image.repository=${controller_repo}" \
    --set "controllerManager.image.tag=${controller_tag}" \
    --set "relatedImages.flightService=${CI_FLIGHT_IMAGE}" \
    --set "relatedImages.restService=${CI_REST_IMAGE}" \
    --set "relatedImages.kubeRbacProxy=${CI_KUBE_RBAC_PROXY_IMAGE}" \
    --set serviceCA.enabled=true \
    --set serviceCA.configMapName=dch-rest-service-ca

kubectl rollout status deployment/dc-controller-manager -n "$CI_CONTROLLER_NAMESPACE" --timeout=300s

# ===================================================================
# DataConnectService CR
# ===================================================================

echo "=== Creating DataConnectService CR ==="

if [[ -z "${CI_ENABLED_CONNECTORS//[[:space:]]/}" ]]; then
    echo "ERROR: CI_ENABLED_CONNECTORS must contain at least one connector" >&2
    exit 1
fi

kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: dataconnecthub.opendatahub.io/v1alpha1
kind: DataConnectService
metadata:
  name: ${CI_DCS_CR_NAME}
spec:
  gateway:
    name: ${CI_GATEWAY_NAME}
    namespace: ${CI_GATEWAY_NAMESPACE}
  trace:
    exporter: "http://otel-collector.${CI_SVC_NAMESPACE}.svc:4317"
    insecure: true
  restService:
    env:
      - name: RUST_LOG
        value: info
  flightService:
    env:
      - name: RUST_LOG
        value: info
EOF

if ! kubectl wait \
    --for=jsonpath='{.status.phase}'=Ready \
    "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
    -n "$CI_SVC_NAMESPACE" \
    --timeout=180s; then
    kubectl get dataconnectservices.dataconnecthub.opendatahub.io "$CI_DCS_CR_NAME" -n "$CI_SVC_NAMESPACE" -o yaml || true
    echo "ERROR: DataConnectService did not become Ready" >&2
    exit 1
fi

echo "=== DataConnectService CR ==="
kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" -n "$CI_SVC_NAMESPACE" -o yaml

echo "=== Waiting for DCH rollout ==="
kubectl rollout status "deployment/${CI_FLIGHT_SERVICE_NAME}" -n "$CI_SVC_NAMESPACE" --timeout=180s
kubectl rollout status "deployment/${CI_REST_SERVICE_NAME}" -n "$CI_SVC_NAMESPACE" --timeout=180s
kubectl get po -n "$CI_SVC_NAMESPACE"

echo "=== Verifying DCH deployment images ==="
assert_deployment_image \
    "dc-controller-manager" \
    "$CI_CONTROLLER_NAMESPACE" \
    "manager" \
    "$CI_CONTROLLER_IMAGE"
assert_deployment_image \
    "$CI_FLIGHT_SERVICE_NAME" \
    "$CI_SVC_NAMESPACE" \
    "flight-server" \
    "$CI_FLIGHT_IMAGE"
assert_deployment_image \
    "$CI_REST_SERVICE_NAME" \
    "$CI_SVC_NAMESPACE" \
    "rest-server" \
    "$CI_REST_IMAGE"

# ===================================================================
# Sample custom connector (user-guide flow)
# ===================================================================

# Mirrors docs/user-guide/custom-connector.md: build the sample image with
# make container-sample (skeleton copy, git-dependency rewrite, Containerfile
# derived from services/flight/Containerfile), then register it on the
# DataConnectService with the connection type documented in the user guide.
if [[ "${CI_SAMPLE_CONNECTOR_ENABLED}" == "true" ]]; then
    echo "=== Deploying sample custom connector ==="

    echo "--- Building sample connector image (make container-sample) ---"
    make -C "$CI_REPO_ROOT" container-sample \
        IMAGE="$CI_SAMPLE_CONNECTOR_IMAGE_BASE" \
        VERSION="$CI_SAMPLE_CONNECTOR_IMAGE_VERSION" \
        CONTAINER_ENGINE=docker

    echo "--- Loading sample connector image into kind ---"
    kind load docker-image "$CI_SAMPLE_CONNECTOR_IMAGE" --name "$CI_KIND_CLUSTER_NAME"

    # TLS origination from the Gateway to the backend Service is owned by
    # the platform: the kind environment uses Istio, so mirror the
    # DestinationRules created for the built-in services.
    echo "--- Creating sample connector DestinationRule ---"
    kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: networking.istio.io/v1
kind: DestinationRule
metadata:
  name: ${sample_service}-tls
spec:
  host: ${sample_service}.${CI_SVC_NAMESPACE}.svc.cluster.local
  trafficPolicy:
    portLevelSettings:
      - port:
          number: 8443
        tls:
          mode: SIMPLE
          insecureSkipVerify: true
EOF

    echo "--- Patching DataConnectService with the sample custom connector ---"
    sample_generation=$(kubectl patch \
        "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
        -n "$CI_SVC_NAMESPACE" --type=merge -p '{
            "spec": {
                "customConnectors": [
                    {
                        "name": "'"${CI_SAMPLE_CONNECTOR_ENTRY}"'",
                        "image": "'"${CI_SAMPLE_CONNECTOR_IMAGE}"'",
                        "connectionType": {
                            "name": "sample",
                            "provider": "sample",
                            "label": "Sample",
                            "description": "Sample custom connector",
                            "credentialsFields": [
                                {
                                    "name": "URI",
                                    "label": "Connection URI",
                                    "required": true,
                                    "type": "string",
                                    "sensitive": false
                                }
                            ]
                        },
                        "serviceConfig": {
                            "replicas": 1,
                            "imagePullPolicy": "IfNotPresent"
                        }
                    }
                ]
            }
        }' -o jsonpath='{.metadata.generation}')

    echo "--- Waiting for the sample custom connector to reconcile ---"
    sample_deadline=$((SECONDS + 300))
    until kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
            -n "$CI_SVC_NAMESPACE" -o jsonpath='{.status.phase}' 2>/dev/null | grep -q '^Ready$' && \
          [[ "$(kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
            -n "$CI_SVC_NAMESPACE" -o jsonpath='{.status.observedGeneration}' 2>/dev/null)" \
            -ge "$sample_generation" ]]; do
        if (( SECONDS >= sample_deadline )); then
            kubectl get "dataconnectservices.dataconnecthub.opendatahub.io/${CI_DCS_CR_NAME}" \
                -n "$CI_SVC_NAMESPACE" -o yaml || true
            kubectl get "initdataconnectiontypes.dataconnecthub.opendatahub.io/${sample_instance}" \
                -n "$CI_SVC_NAMESPACE" -o yaml || true
            echo "ERROR: sample custom connector did not reconcile to Ready" >&2
            exit 1
        fi
        sleep 2
    done

    kubectl rollout status "deployment/${sample_service}" -n "$CI_SVC_NAMESPACE" --timeout=180s

    # Completed = registered; AlreadyExists = the type name is one-shot
    # (REST is append-only), which is equally terminal.
    echo "--- Waiting for the sample connection type to register ---"
    sample_idct_deadline=$((SECONDS + 180))
    until kubectl get "initdataconnectiontypes.dataconnecthub.opendatahub.io/${sample_instance}" \
            -n "$CI_SVC_NAMESPACE" -o jsonpath='{.status.phase}' 2>/dev/null | \
            grep -Eq '^(Completed|AlreadyExists)$'; do
        if (( SECONDS >= sample_idct_deadline )); then
            kubectl get "initdataconnectiontypes.dataconnecthub.opendatahub.io/${sample_instance}" \
                -n "$CI_SVC_NAMESPACE" -o yaml || true
            echo "ERROR: sample connection type did not register" >&2
            exit 1
        fi
        sleep 2
    done

    assert_deployment_image \
        "$sample_service" \
        "$CI_SVC_NAMESPACE" \
        "flight-server" \
        "$CI_SAMPLE_CONNECTOR_IMAGE"
fi

# ===================================================================
# Flight metrics NodePort (mapped to localhost via kind extraPortMappings)
# ===================================================================

echo "=== Creating flight metrics NodePort service ==="
kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: v1
kind: Service
metadata:
  name: flight-metrics-nodeport
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: ${CI_DCS_CR_NAME}-flight
  ports:
  - port: 9090
    targetPort: 9090
    nodePort: ${CI_FLIGHT_METRICS_NODE_PORT}
EOF

# ===================================================================
# REST metrics NodePort (mapped to localhost via kind extraPortMappings)
# ===================================================================

echo "=== Creating REST metrics NodePort service ==="
kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: v1
kind: Service
metadata:
  name: rest-metrics-nodeport
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: rest-service
  ports:
  - port: 9090
    targetPort: 9090
    nodePort: ${CI_REST_METRICS_NODE_PORT}
EOF

# ===================================================================
# Jaeger query NodePort (mapped to localhost via kind extraPortMappings)
# ===================================================================

echo "=== Creating Jaeger query NodePort service ==="
kubectl apply -n "$CI_SVC_NAMESPACE" -f - <<EOF
apiVersion: v1
kind: Service
metadata:
  name: jaeger-query-nodeport
spec:
  type: NodePort
  selector:
    app: jaeger
  ports:
  - port: 16686
    targetPort: 16686
    nodePort: ${CI_JAEGER_NODE_PORT}
EOF

# ===================================================================
# Legacy connection import fixtures (ODH Dashboard ConfigMaps + Secrets)
# ===================================================================

echo "=== Creating legacy connection import fixtures ==="
kubectl create namespace "$CI_TENANT_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# s3 connection type (mirrors odh-dashboard/manifests/base/connection-types/s3.yaml;
# should be skipped — covered by built-in S3 type)
kubectl apply -n "$CI_TENANT_NAMESPACE" -f - <<'EOF'
apiVersion: v1
kind: ConfigMap
metadata:
  name: s3
  labels:
    opendatahub.io/connection-type: "true"
  annotations:
    openshift.io/display-name: "S3 compatible object storage - v1"
    openshift.io/description: "Connect to storage systems that are compatible with Amazon S3"
data:
  category: '["Object storage"]'
  fields: |
    [
      {"type":"short-text","name":"Access key","envVar":"AWS_ACCESS_KEY_ID","required":true,"properties":{}},
      {"type":"hidden","name":"Secret key","envVar":"AWS_SECRET_ACCESS_KEY","required":true,"properties":{}},
      {"type":"short-text","name":"Endpoint","envVar":"AWS_S3_ENDPOINT","required":true,"properties":{}},
      {"type":"short-text","name":"Region","envVar":"AWS_DEFAULT_REGION","required":false,"properties":{}},
      {"type":"short-text","name":"Bucket","envVar":"AWS_S3_BUCKET","required":false,"properties":{}}
    ]
EOF

# oci-v1 connection type (mirrors odh-dashboard/manifests/base/connection-types/oci-v1.yaml;
# should be skipped — covered by built-in OCI type)
kubectl apply -n "$CI_TENANT_NAMESPACE" -f - <<'EOF'
apiVersion: v1
kind: ConfigMap
metadata:
  name: oci-v1
  labels:
    opendatahub.io/connection-type: "true"
  annotations:
    openshift.io/display-name: "OCI compliant registry - v1"
    openshift.io/description: "Connect to an OCI-compliant container registry"
data:
  category: '["Container registry"]'
  fields: |
    [
      {"type":"dropdown","name":"Access type","description":"Use the push access type for uploading data, pull for accessing resources, or both.","envVar":"ACCESS_TYPE","properties":{"variant":"multi","items":[{"label":"Push secret","value":"Push"},{"label":"Pull secret","value":"Pull"}]}},
      {"type":"file","name":"Secret details","envVar":".dockerconfigjson","properties":{"deferInput":true,"extensions":[".dockerconfigjson",".json"],"helperText":"Secret details are visible to users with access to the project."}},
      {"type":"short-text","name":"Registry host","envVar":"OCI_HOST","properties":{}}
    ]
EOF

# uri-v1 connection type (should be skipped — covered by built-in URI type)
kubectl apply -n "$CI_TENANT_NAMESPACE" -f - <<'EOF'
apiVersion: v1
kind: ConfigMap
metadata:
  name: uri-v1
  labels:
    opendatahub.io/connection-type: "true"
  annotations:
    openshift.io/display-name: "URI - v1"
    openshift.io/description: "URI connection type"
data:
  category: '["URI"]'
  fields: |
    [{"type":"uri","name":"URI","envVar":"URI","required":true,"properties":{}}]
EOF

# Legacy S3 connection Secret (should resolve to built-in S3 via alias)
kubectl create secret generic e2e-legacy-s3-conn \
    -n "$CI_TENANT_NAMESPACE" \
    --from-literal=AWS_ACCESS_KEY_ID=e2e-test-key \
    --from-literal=AWS_SECRET_ACCESS_KEY=e2e-test-secret \
    --from-literal=AWS_S3_ENDPOINT=http://example.com:9000 \
    --from-literal=AWS_DEFAULT_REGION=us-east-1 \
    --from-literal=AWS_S3_BUCKET=e2e-test-bucket \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label secret e2e-legacy-s3-conn -n "$CI_TENANT_NAMESPACE" \
    opendatahub.io/dashboard=true --overwrite >/dev/null
kubectl annotate secret e2e-legacy-s3-conn -n "$CI_TENANT_NAMESPACE" \
    openshift.io/display-name="E2E Legacy S3 Connection" \
    openshift.io/description="E2E legacy S3 description" \
    opendatahub.io/connection-type-ref=s3 \
    --overwrite >/dev/null

# Legacy OCI connection Secret (should resolve to built-in OCI via alias)
kubectl create secret generic e2e-legacy-oci-conn \
    -n "$CI_TENANT_NAMESPACE" \
    --from-literal=ACCESS_TYPE='["Pull"]' \
    --from-literal=OCI_HOST=registry.example.com \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label secret e2e-legacy-oci-conn -n "$CI_TENANT_NAMESPACE" \
    opendatahub.io/dashboard=true --overwrite >/dev/null
kubectl annotate secret e2e-legacy-oci-conn -n "$CI_TENANT_NAMESPACE" \
    openshift.io/display-name="E2E Legacy OCI Connection" \
    opendatahub.io/connection-type-ref=oci-v1 \
    --overwrite >/dev/null

# Legacy URI connection Secret (should resolve to built-in URI via alias)
kubectl create secret generic e2e-legacy-uri-conn \
    -n "$CI_TENANT_NAMESPACE" \
    --from-literal=URI=https://example.com/api \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl label secret e2e-legacy-uri-conn -n "$CI_TENANT_NAMESPACE" \
    opendatahub.io/dashboard=true --overwrite >/dev/null
kubectl annotate secret e2e-legacy-uri-conn -n "$CI_TENANT_NAMESPACE" \
    openshift.io/display-name="E2E Legacy URI Connection" \
    opendatahub.io/connection-type-ref=uri-v1 \
    --overwrite >/dev/null

# ===================================================================
# Tenant data sources for E2E connectors
# ===================================================================

if has_connector postgres; then
    echo "=== Deploying tenant PostgreSQL ==="
    if [[ "$CI_SSL_ENABLED" != "true" ]]; then
        echo "ERROR: PostgreSQL E2E requires CI_SSL_ENABLED=true for certificate authentication" >&2
        exit 1
    fi
    # --pgvector: e2e/tests/test_flight_pgvector.py needs the extension.
    tenant_pg_args=(-n "$CI_TENANT_NAMESPACE" -r "$CI_TENANT_PG_HOST" -u "$CI_TENANT_PG_USER" -p "$CI_TENANT_PG_PASSWORD" -d "$CI_TENANT_PG_DATABASE" -t "180s" --pgvector)
    tenant_pg_args+=(--ssl --client-cert-auth)
    bash "$CI_REPO_ROOT/hack/install-postgresql.sh" "${tenant_pg_args[@]}"
fi

if has_connector neo4j; then
    echo "=== Deploying tenant Neo4j ==="
    neo4j_args=(-n "$CI_TENANT_NAMESPACE" -r "$CI_TENANT_NEO4J_HELM_RELEASE" -p "$CI_TENANT_NEO4J_ADMIN_PASSWORD")
    if [[ "$CI_SSL_ENABLED" == "true" ]]; then
        neo4j_args+=(--ssl)
    fi
    bash "$CI_REPO_ROOT/hack/install-neo4j.sh" "${neo4j_args[@]}"
fi

if has_connector elasticsearch; then
    echo "=== Deploying tenant Elasticsearch ==="
    elasticsearch_args=(-n "$CI_TENANT_NAMESPACE" -r "$CI_TENANT_ES_HELM_RELEASE" -p "$CI_TENANT_ES_PASSWORD")
    if [[ "$CI_SSL_ENABLED" == "true" ]]; then
        elasticsearch_args+=(--ssl)
    fi
    bash "$CI_REPO_ROOT/hack/install-elasticsearch.sh" "${elasticsearch_args[@]}"
fi

if has_connector milvus; then
    echo "=== Deploying tenant Milvus ==="
    milvus_args=(-n "$CI_TENANT_NAMESPACE")
    if [[ "$CI_SSL_ENABLED" == "true" ]]; then
        milvus_args+=(--ssl)
    fi
    bash "$CI_REPO_ROOT/hack/install-milvus.sh" "${milvus_args[@]}"
fi

if has_connector s3; then
    echo "=== Deploying tenant SeaweedFS (S3) ==="
    s3_args=(
        -n "$CI_TENANT_NAMESPACE"
        -r "$CI_TENANT_S3_RELEASE"
        -u "$CI_TENANT_S3_ACCESS_KEY"
        -p "$CI_TENANT_S3_SECRET_KEY"
        -b "$CI_TENANT_S3_BUCKET"
        -i "$CI_TENANT_S3_IMAGE"
        -m "$CI_TENANT_S3_CLIENT_IMAGE"
    )
    if [[ "$CI_SSL_ENABLED" == "true" ]]; then
        s3_args+=(--ssl)
    fi
    bash "$CI_REPO_ROOT/hack/install-seaweedfs.sh" "${s3_args[@]}"
fi

echo "=== Deployment complete ==="
