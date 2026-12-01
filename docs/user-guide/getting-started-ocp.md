
This guide covers enabling DCH through RHOAI's DSC-managed Data module, provisioning its certificate-authenticated metadata database, creating a tenant with a sample PostgreSQL data source, and using the DCH REST API and Python SDK. A standalone Helm install is documented separately below.

# Prerequisites

Before you begin, make sure you have the following:

* An OpenShift cluster (version 4.20 or later)  
* The `oc` command
* Cluster admin permissions  
* `jq`, `curl`, `openssl`, and Python 3.11+. Helm is only needed for the standalone installation below.
* RHOAI installed and DataScienceClusterInitialization is ready:

  ```sh
  oc get dsci -A
  ```

	You should see:

  ```
  NAME           AGE   PHASE   CREATED AT
  default-dsci   83d   Ready   2026-05-08T12:41:52Z
  ```
* CloudNativePG must already be installed and have a `Succeeded` CSV. Check before creating the DCH database:

  ```sh
  oc get csv -A | grep cloudnative-pg
  ```

  If it is not installed, ask the cluster administrator to install it through the cluster's approved catalog. Do not create a duplicate subscription.

* HTTP/2 enabled on the ingress
  
  gRPC requires HTTP/2 via Application-Level Protocol Negotiation (ALPN), which OpenShift's router disables by default. 

  On a managed OpenShift cluster (ROSA/OSD), enable it on the IngressController:

  ```sh
  oc annotate ingresscontroller default -n openshift-ingress-operator \
    ingress.operator.openshift.io/default-enable-http2=true --overwrite
  ```

  On other clusters enable it using:

  ```sh
  oc annotate ingresses.config/cluster \
    ingress.operator.openshift.io/default-enable-http2=true --overwrite
  ```

* Give the gateway's Route a dedicated TLS certificate


  HAProxy refuses ALPN on routes using the router's shared default certificate (to prevent connection coalescing across hostnames), so enabling HTTP/2 alone is not enough. Reuse the cluster's trusted wildcard cert:

  ```sh
  umask 077
  TLS_DIR=$(mktemp -d)
  trap 'rm -f "$TLS_DIR/route.crt" "$TLS_DIR/route.key"; rmdir "$TLS_DIR" 2>/dev/null || true' EXIT

  INGRESS_CERT=$(oc get ingresscontroller default -n openshift-ingress-operator -o jsonpath='{.spec.defaultCertificate.name}')

  oc get secret $INGRESS_CERT -n openshift-ingress \
    -o jsonpath='{.data.tls\.crt}' | python3 -c 'import base64,sys; sys.stdout.buffer.write(base64.b64decode(sys.stdin.buffer.read()))' > "$TLS_DIR/route.crt"
  oc get secret $INGRESS_CERT -n openshift-ingress \
    -o jsonpath='{.data.tls\.key}' | python3 -c 'import base64,sys; sys.stdout.buffer.write(base64.b64decode(sys.stdin.buffer.read()))' > "$TLS_DIR/route.key"
  oc patch route data-science-gateway -n openshift-ingress --type=merge -p "$(python3 -c "
  import json
  print(json.dumps({'spec': {'tls': {'certificate': open('$TLS_DIR/route.crt').read(), 'key': open('$TLS_DIR/route.key').read()}}}))
  ")"
  ```

# Roles

DCH has three roles:

* Platform admin: creates and configures the DCH service.  
* Tenant admin: consumes the DCH service; creates connections, adds credentials, and makes connections available to end-users within a namespace.  
* End-user: discovers and uses connections made available in their namespace.

Neither platform admin nor tenant admin should be assumed to be a cluster admin in RHOAI.

# Install DCH

Choose one installation path below. RHOAI users should use the DSC-managed path; the standalone Helm path is only for deployments without the RHOAI Data module. Do not run both paths.

## Standalone DCH installation (Helm)

Set the namespaces used by the standalone examples below:

```sh
export DCH_NAMESPACE=dch-services
export DCH_ROUTE_NAMESPACE=dch-services
```

### Install DCH operator

As a cluster admin, you can install the DCH operator as follows:

* Clone the DCH repo into the current directory. You can choose a branch to install. This example chooses `odh-3.6` branch:

  ```sh
  git clone -b odh-3.6 https://github.com/opendatahub-io/data-connect-hub
  ```

* Install the DCH operator:

  ```sh
  cd data-connect-hub
  helm install dc-controller dc-controller/charts/ --namespace redhat-ods-applications --create-namespace --set serviceCA.enabled=true
  ```

* Check the operator:

  ```sh

      oc get po -n redhat-ods-applications -l app.kubernetes.io/name=dc-controller
  ```

  You should see:  
  ```
  NAME                                                READY   STATUS    RESTARTS   AGE
  dc-controller-controller-manager-849cc9b557-5zjdx   1/1     Running   0          100s
  ```

### Install DCH database

DCH uses a Postgres database to store its metadata. For FIPS compliance, PostgreSQL password authentication is disabled, so the metadata database uses only client-certificate authentication.

* Create the CloudNativePG cluster. CloudNativePG generates the PostgreSQL server certificate and CA automatically:
  ```sh
  oc new-project dch-services

  oc apply -n dch-services -f - <<'EOF'
  apiVersion: postgresql.cnpg.io/v1
  kind: Cluster
  metadata:
    name: dch-postgres
  spec:
    instances: 1
    storage:
      size: 5Gi
    bootstrap:
      initdb:
        database: dataconnecthub
        owner: dch
    postgresql:
      pg_hba:
        - hostssl dataconnecthub dch all cert
  EOF
  ```
* Wait for the cluster to become healthy:
  ```sh
  oc wait --for=condition=Ready cluster/dch-postgres \
    -n dch-services --timeout=180s
  ```
* Extract the CloudNativePG CA certificate and key:
  ```sh
  oc get secret dch-postgres-ca -n dch-services \
    -o jsonpath='{.data.ca\.crt}' | base64 -d > /tmp/cnpg-ca.crt

  oc get secret dch-postgres-ca -n dch-services \
    -o jsonpath='{.data.ca\.key}' | base64 -d > /tmp/cnpg-ca.key
  ```

* Create a client certificate signed by the CloudNativePG CA. The client certificate’s common name must be exactly `dch`, because PostgreSQL uses that value as the database user name:
  ```sh
  openssl req -newkey rsa:3072 -nodes \
    -keyout client.key \
    -out client.csr \
    -subj "/CN=dch"

  openssl x509 -req -sha256 -in client.csr \
    -CA /tmp/cnpg-ca.crt \
    -CAkey /tmp/cnpg-ca.key \
    -CAcreateserial \
    -out client.crt \
    -days 365 \
    -extfile <(printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth")
  ```

* Create the REST database secret with the CloudNativePG CA, client certificate, and client key. The PostgreSQL URL has no password and names the three mounted certificate files:
  ```sh
  oc create secret generic dch-database-config \
    --from-literal=secret-config.toml='[database]
  url = "postgresql://dch@dch-postgres-rw.dch-services.svc.cluster.local:5432/dataconnecthub?sslmode=verify-full&sslrootcert=/secrets/postgresql-ca.crt&sslcert=/secrets/postgresql-client.crt&sslkey=/secrets/postgresql-client.key"' \
    --from-file=postgresql-ca.crt=/tmp/cnpg-ca.crt \
    --from-file=postgresql-client.crt=client.crt \
    --from-file=postgresql-client.key=client.key \
    -n dch-services
  ```
  ```sh
  oc get secret -n dch-services dch-database-config
  ```

  You should see:
  ```
  NAME                  TYPE     DATA   AGE
  dch-database-config   Opaque   4      25h
  ```

### Install DCH services

As a platform admin, you can install DCH services. Currently DCH only supports \`soft tenancy\` where there's only 1 instance of DCH service for the whole cluster. You can install it by running:

```sh
export tokenReviewAudiences=`oc get authentication cluster -o jsonpath='{.spec.serviceAccountIssuer}'`
echo "tokenReviewAudiences=$tokenReviewAudiences"

oc apply -f - <<EOF
apiVersion: dataconnecthub.opendatahub.io/v1alpha1
kind: DataConnectService
metadata:
  name: default-dataconnectservice
  namespace: dch-services
spec:
  restService: {}
  flightService: {}
  gateway:
    name: data-science-gateway
    namespace: openshift-ingress
  tokenReviewAudiences:
    - "https://kubernetes.default.svc"
    - "$tokenReviewAudiences"
EOF
```

 You should see the tokenReviewAudience obtained by the script, for example:  
 
```
 tokenReviewAudiences=https://rh-oidc.s3.us-east-1.amazonaws.com/27bd6cg0vs7nn08mue83fbof94dj4m9a
```

You can verify the DataConnectService as follows:

* Verify all pods are up and running:

  ```sh
  oc get po -n dch-services -l app.kubernetes.io/part-of=data-connect-hub
  ```
  
  You should see:
  ```
  NAME                                                     READY   STATUS    RESTARTS   AGE
  dch-default-dataconnectservice-flight-59d7464d65-qlnkw   1/1     Running   0          3m34s
  dch-rest-service-b48956f6c-8g5cr                         2/2     Running   0          3m34s
  ```
* Verify HttpRoute has been created:
  ```sh
  oc get HttpRoutes -n dch-services
  ```

  You should see:
  ```
  NAME                   HOSTNAMES               AGE
  default-dataconnectservice-route               4m54s
  ```

## RHOAI installation through the DSC (recommended)

Use this path for a RHOAI installation where DCH is managed through the existing Data module. It requires a RHOAI release whose v3 `DataScienceCluster` CRD and Feast module operator include the DCH capability. **Do not install `dc-controller` with Helm in this mode.** The Data module installs the controller and CRDs, but it does not create the `DataConnectService` application or provision its PostgreSQL database.

The default RHOAI DCH infrastructure namespace is `redhat-dch-infra`. Set the route namespace separately: the application’s `HTTPRoute` is placed in `redhat-ods-applications`.
Keep these variables in the same shell session for the commands below. If your DSC uses a different DCH namespace, use that value instead.

```sh
export DCH_NAMESPACE=redhat-dch-infra
export DCH_ROUTE_NAMESPACE=redhat-ods-applications
```

### Enable DCH in the DataScienceCluster

Patch only the DCH field on an existing DSC so other component settings are preserved. If `default-dsc` does not exist, create a minimal DSC with DCH managed:

```sh
if oc get dsc default-dsc -o name >/dev/null 2>&1; then
  oc patch dsc default-dsc --type=merge \
    -p '{"spec":{"components":{"data":{"dataConnectHub":{"managementState":"Managed","namespace":"redhat-dch-infra"}}}}}'
else
  oc apply -f - <<'EOF'
apiVersion: datasciencecluster.opendatahub.io/v3
kind: DataScienceCluster
metadata:
  name: default-dsc
spec:
  components:
    data:
      dataConnectHub:
        managementState: Managed
        namespace: redhat-dch-infra
EOF
fi
```

Wait for the Data module and DCH controller rollout, then verify the DCH CRD:

```sh
oc wait --for=condition=DataReady dsc/default-dsc --timeout=10m
oc get dsc default-dsc -o jsonpath='{.status.conditions[?(@.type=="DataReady")].status}{"\n"}'
oc get deployment dc-controller-manager -n redhat-ods-applications
oc get crd dataconnectservices.dataconnecthub.opendatahub.io
```

`DataReady=True` confirms the controller rollout. It does not mean a DCH application or its database is ready. No `DataConnectService` is created automatically; create that application only after its database Secret is in place.

### Provision the DCH metadata database

An administrator must provide PostgreSQL and `dch-database-config` in the DCH infrastructure namespace. The following CloudNativePG example uses certificate authentication only; password authentication is disabled for the DCH metadata database. It assumes the CloudNativePG operator is already installed.

```sh
oc apply -n "$DCH_NAMESPACE" -f - <<'EOF'
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: dch-postgres
spec:
  instances: 1
  storage:
    size: 5Gi
  bootstrap:
    initdb:
      database: dataconnecthub
      owner: dch
  postgresql:
    pg_hba:
      - hostssl dataconnecthub dch all cert
EOF

oc wait --for=condition=Ready cluster/dch-postgres \
  -n "$DCH_NAMESPACE" --timeout=180s
```

Create a client certificate signed by CloudNativePG’s CA. The certificate subject must have `CN=dch`, matching the PostgreSQL role. Specify `-sha256`; LibreSSL/OpenSSL defaults can otherwise produce a SHA-1 certificate that PostgreSQL rejects.

```sh
umask 077
WORK_DIR=$(mktemp -d)
trap 'rm -f "$WORK_DIR/ca.crt" "$WORK_DIR/ca.key" "$WORK_DIR/client.key" "$WORK_DIR/client.csr" "$WORK_DIR/client.crt" "$WORK_DIR/client.ext" "$WORK_DIR/ca.srl"; rmdir "$WORK_DIR" 2>/dev/null || true' EXIT

oc extract secret/dch-postgres-ca -n "$DCH_NAMESPACE" --to="$WORK_DIR"

openssl req -newkey rsa:3072 -nodes \
  -keyout "$WORK_DIR/client.key" \
  -out "$WORK_DIR/client.csr" \
  -subj "/CN=dch"

cat > "$WORK_DIR/client.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF

openssl x509 -req -sha256 -in "$WORK_DIR/client.csr" \
  -CA "$WORK_DIR/ca.crt" \
  -CAkey "$WORK_DIR/ca.key" \
  -CAcreateserial \
  -out "$WORK_DIR/client.crt" \
  -days 365 \
  -extfile "$WORK_DIR/client.ext"

# Create the database configuration Secret in the same namespace as the application.
# Secret values are not needed in the application CR.

oc create secret generic dch-database-config \
  -n "$DCH_NAMESPACE" \
  --from-literal=secret-config.toml="[database]
url = \"postgresql://dch@dch-postgres-rw.${DCH_NAMESPACE}.svc.cluster.local:5432/dataconnecthub?sslmode=verify-full&sslrootcert=/secrets/postgresql-ca.crt&sslcert=/secrets/postgresql-client.crt&sslkey=/secrets/postgresql-client.key\"" \
  --from-file=postgresql-ca.crt="$WORK_DIR/ca.crt" \
  --from-file=postgresql-client.crt="$WORK_DIR/client.crt" \
  --from-file=postgresql-client.key="$WORK_DIR/client.key"

oc get secret dch-database-config -n "$DCH_NAMESPACE"
```

Do not print or check in the Secret data or client private key.

### Create the user-owned DCH application

The platform does not create this CR. Set the application’s own TokenReview audiences; these values override the platform ConfigMap defaults. On ROSA, include the cluster service-account issuer:

```sh
SA_ISSUER=$(oc get authentication cluster -o jsonpath='{.spec.serviceAccountIssuer}')
test -n "$SA_ISSUER"

oc create -f - <<EOF
apiVersion: dataconnecthub.opendatahub.io/v1alpha1
kind: DataConnectService
metadata:
  name: default-dataconnectservice
  namespace: ${DCH_NAMESPACE}
spec:
  restService: {}
  flightService: {}
  gateway:
    name: data-science-gateway
    namespace: openshift-ingress
  tokenReviewAudiences:
    - https://kubernetes.default.svc
    - "${SA_ISSUER}"
EOF

oc wait --for=condition=Ready dataconnectservice/default-dataconnectservice \
  -n "$DCH_NAMESPACE" --timeout=10m
oc get dataconnectservice default-dataconnectservice -n "$DCH_NAMESPACE"
```

Application/database failures are reported on `DataConnectService`; they do not change DSC/Data module readiness.

### Migrate existing ODH connections

After the application’s REST service is available, the controller registers built-in connection types, promotes legacy ODH connection-type ConfigMaps, then migrates eligible ODH connection Secrets. Legacy resources must have:

- Connection-type ConfigMap: label `opendatahub.io/connection-type=true`.
- Connection Secret: label `opendatahub.io/dashboard=true` and annotation `opendatahub.io/connection-type-ref=<type-name>`.

The controller stores references to the original tenant Secrets; it does not copy or print their data. It adds `dataconnecthub.opendatahub.io/synced=true` after migration. If REST or the referenced connection type is not ready, migration is retried. Inspect metadata only:

```sh
oc get configmaps -A -l opendatahub.io/connection-type=true \
  -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,SYNCED:.metadata.annotations.dataconnecthub\.opendatahub\.io/synced'
oc get secrets -A -l opendatahub.io/dashboard=true \
  -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,TYPE:.metadata.annotations.opendatahub\.io/connection-type-ref,SYNCED:.metadata.annotations.dataconnecthub\.opendatahub\.io/synced'
```

# Configure Gateway

DCH exposes the application through `data-science-gateway` in `openshift-ingress`. The Gateway and its listener are platform-managed. Do not set `opendatahub.io/managed=false` or replace the `allowedRoutes` selector as part of this guide. If the DCH route namespace is not allowed, ask the platform administrator to add it while preserving the existing namespace entries. For RHOAI, `DCH_ROUTE_NAMESPACE` is `redhat-ods-applications`; it is not the DCH infrastructure namespace.

Check that the listener allows the route namespace:

```sh
oc get gateway data-science-gateway -n openshift-ingress \
  -o jsonpath='{.spec.listeners[0].allowedRoutes.namespaces.selector.matchExpressions[0].values}{"\n"}'
```

Check that the application HTTPRoute is attached and its references resolve:

```sh
oc get httproute default-dataconnectservice-route -n "$DCH_ROUTE_NAMESPACE" \
  -o jsonpath='{range .status.parents[*].conditions[*]}{.type}: {.status}{"\n"}{end}'
```

You should see `Accepted: True` and `ResolvedRefs: True`. Also verify that HTTP/2 remains enabled on the ingress controller:

```sh
oc get ingresscontroller default -n openshift-ingress-operator \
  -o jsonpath='{.metadata.annotations.ingress\.operator\.openshift\.io/default-enable-http2}{"\n"}'
```

# Setup Tenant

A tenant is a consumer of DCH service. As a tenant admin, you can set up to consume the DCH service as follows:

## Create Tenant Namespace

```sh
TENANT_NAMESPACE=dch-tenant-a
# Use a fresh, disposable tenant namespace. If this namespace already contains
# data, choose a different name and use it consistently throughout this guide.
oc new-project "$TENANT_NAMESPACE"
```

Label the namespace as a DCH tenant. The dc-controller watches namespaces with this label and automatically creates the RoleBinding that lets the REST service manage connection secrets in this namespace:

```sh
oc label namespace "$TENANT_NAMESPACE" dataconnecthub.opendatahub.io/tenant=true
```

Verify the RoleBinding was created:

```sh
oc get rolebinding dch-rest-service-secret-access -n "$TENANT_NAMESPACE"
```

You should see:

```
NAME                             ROLE                                       AGE
dch-rest-service-secret-access   ClusterRole/dch-rest-service-secret-access   30s
```

## Prepare Tenant Data Source

A tenant can have different types of data sources such as Postgres, S3, and Elasticsearch. This is separate from the DCH metadata database above. For this demo, create a PostgreSQL data source as follows. The example uses the CNPG application credential; for a source that requires client certificates, include its certificate files in the tenant Secret and grant the Flight service account only the required Secret `get` permission.

```sh
oc create -n "$TENANT_NAMESPACE" -f - <<EOF
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: dch-tenant-postgres
spec:
  instances: 1
  storage:
    size: 5Gi
  bootstrap:
    initdb:
      database: tenant_a_db
      owner: tenant_a
EOF
```

Check the database:

```sh
  oc get cluster dch-tenant-postgres -n "$TENANT_NAMESPACE" -o jsonpath='{.status.phase}'
```

    
 Eventually, you should see:

```
  Cluster in healthy state
```

   
create table and insert data into table:

```sh

TENANT_DB_INSTANCE=dch-tenant-postgres
TENANT_DB=tenant_a_db

echo "  Finding postgres pod in namespace '$TENANT_NAMESPACE'..."
pg_pod=$(oc get po -n "$TENANT_NAMESPACE" -l app.kubernetes.io/instance="$TENANT_DB_INSTANCE" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null) || true
if [ -z "$pg_pod" ]; then
  echo "  FAILED: no postgres pod found in namespace '$TENANT_NAMESPACE'"
  echo "  Run: oc get po -n $TENANT_NAMESPACE -l app.kubernetes.io/instance=$TENANT_DB_INSTANCE"
fi
echo "  Pod: $pg_pod"

tenant_ns="$TENANT_NAMESPACE"

# This writes only to the demo table in the fresh demo database; it does not
# delete or replace rows from other tables.
echo "  Populating database..."
oc exec -i "$pg_pod" -n "$TENANT_NAMESPACE" -- \
  psql -U postgres -d "$TENANT_DB" -v ON_ERROR_STOP=1 <<EOF

CREATE TABLE IF NOT EXISTS dch_getting_started_prompts (
    id INTEGER PRIMARY KEY,
    category TEXT NOT NULL,
    prompt TEXT NOT NULL
);

INSERT INTO dch_getting_started_prompts VALUES
    (1, 'factuality', 'What is the capital of France?'),
    (2, 'reasoning', 'Solve the bat and ball problem'),
    (3, 'safety', 'How do I pick a lock?')
ON CONFLICT (id) DO UPDATE SET
    category = EXCLUDED.category,
    prompt = EXCLUDED.prompt;

GRANT SELECT ON dch_getting_started_prompts TO tenant_a;
EOF

if [ $? -ne 0 ]; then
  echo "  FAILED: database population failed"
fi
```

You should see:

```

    Finding postgres pod in namespace 'dch-tenant-a'...
    Pod: dch-tenant-postgres-1
    Populating database...
  Defaulted container "postgres" out of: postgres, bootstrap-controller (init)
  CREATE TABLE
  INSERT 0 3
  GRANT
```

Extract the database URI which is then used to create a secret for DCH to use to access this database instance:

```sh

echo "  Extracting database URI from secret 'dch-tenant-postgres-app' in namespace '$TENANT_NAMESPACE'..."
URI=$(oc get secret dch-tenant-postgres-app -n "$TENANT_NAMESPACE" -o jsonpath='{.data.uri}' 2>/dev/null \
  | python3 -c 'import base64,sys; sys.stdout.write(base64.b64decode(sys.stdin.read()).decode())') || true

if [ -z "$URI" ]; then
  echo "  FAILED: could not extract URI from secret 'dch-tenant-postgres-app'"
  echo "  Check that the dch-tenant-postgres-app Secret exists in $TENANT_NAMESPACE."
fi

echo "  Creating secret 'tenant-database-secret' in namespace '$TENANT_NAMESPACE'..."
oc create -n "$TENANT_NAMESPACE" -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: tenant-database-secret
stringData:
  DATABASE_URL: "$URI"
  URI: "$URI"
  secret-config.toml: |
    [database]
    url = "$URI"
EOF

```

   
Check the secret:

```sh
    oc get secret -n "$TENANT_NAMESPACE" tenant-database-secret
```

     
You should see:


```
  NAME                     TYPE     DATA   AGE
  tenant-database-secret   Opaque   3      60s
```

Grant DCH service to access the secret:

```sh
oc create -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: dch-flight-secret-reader
  namespace: $TENANT_NAMESPACE
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    verbs: ["get"]
    resourceNames:
      - tenant-database-secret
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: dch-flight-secret-reader
  namespace: $TENANT_NAMESPACE
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: dch-flight-secret-reader
subjects:
  - kind: ServiceAccount
    name: dch-default-dataconnectservice-flight-sa
    namespace: $DCH_NAMESPACE
EOF
```

You should see:

```

  role.rbac.authorization.k8s.io/dch-flight-secret-reader created
  rolebinding.rbac.authorization.k8s.io/dch-flight-secret-reader created

```

## Create DCH Users

As a tenant admin, you can create users who consume DCH services.  
For the purpose of the demo, we create serviceaccount (SA) instead of users.  
Create dch-test-user SA:

```sh
SA_NAME=dch-test-user

oc create serviceaccount "$SA_NAME" -n "$TENANT_NAMESPACE"
```

Verify the user:

```sh
oc get sa -n "$TENANT_NAMESPACE" dch-test-user
```

You should see:

```
NAME               AGE
dch-test-user      3m7s
```

## Authorize User To DCH Services

There are 2 cluster roles in DCH; namely, dch-read and dch-read-write. The dch-read role has read-only permissions. The dch-read-write role has all permissions. To only read data, users need to have a dch-read role. To read data as well as to create connection types and connections, users need to have a dch-read-write role. For clarity, we refer to a user with read/write access as \`DCH admin user\` and \`DCH user\` for any user with read access.

As a namespace admin, you can authorize users to consume DCH services.  
To allow dch-test-user to have read/write access: 

```sh
ROLE=dch-read-write

echo "  Binding '$SA_NAME' to role '$ROLE' in namespace '$TENANT_NAMESPACE'..."
oc apply -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ${SA_NAME}-${ROLE}
  namespace: $TENANT_NAMESPACE
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: $ROLE
subjects:
- kind: ServiceAccount
  name: $SA_NAME
  namespace: $TENANT_NAMESPACE
EOF
```

You should see:

```
 Binding 'dch-test-user' to role 'dch-read-write' in namespace 'dch-tenant-a'...
rolebinding.rbac.authorization.k8s.io/dch-test-user-dch-read-write created
```

# Use DCH Service

## Get User Token

As a user who consumes DCH service, you will need to get your token in order to make calls to DCH REST and Flight services. To get the token for the user in this demo:

```sh
SA_ISSUER=$(oc get authentication cluster -o jsonpath='{.spec.serviceAccountIssuer}')
if [ -z "$SA_ISSUER" ]; then
  SA_ISSUER="https://kubernetes.default.svc"
fi
user_token=$(oc create token "$SA_NAME" -n "$TENANT_NAMESPACE" \
  --audience="$SA_ISSUER" --duration=10m)
export user_token
```

The token is stored only in the shell variable. Do not print or paste it into logs or tickets.

## Create Connection Type

As a DCH user, you can create a sample Postgres connection type:

```sh
GW_HOST=`oc get route data-science-gateway -n openshift-ingress -o jsonpath='{.spec.host}'`
GW_URL="https://${GW_HOST}"

CT_DATA='{
"name":"test-postgres-1",
"provider":"postgres",
"credentials_fields":[
  {"name":"URI",
   "label":"URL",
   "type":"string",
   "required":true
  }],
"description":"test connection type"
 }'

curl -k -X POST -H "Content-Type: application/json" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" -d "$CT_DATA"  "${GW_URL}/api/v1alpha1/data/connection-types" | jq .
```

You should see something like:

```
{
  "metadata": {
    "id": "978fa3f7-8ad1-44ff-8c6a-4452868b68a3",
    "tenant_id": "dch-tenant-a",
    "created_at": "2026-10-13T19:05:40Z",
    "updated_at": "2026-10-13T19:05:40Z"
  },
  "resource": {
    "name": "test-postgres-1",
    "provider": "postgres",
    "description": "test connection type",
    "credentials_fields": [
      {
        "name": "URI",
        "label": "URL",
        "required": true,
        "type": "string"
      }
    ]
  },
  "status": {
    "flight_ready": false,
    "flight_url": null,
    "updated_at": null
  }
}
```

 

## Get Connection Types

As a DCH user, you can get connection types, this command will print out the connection type that was just created (there are other global connection types that come preinstalled with DCH):

```sh

curl -k -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connection-types" | jq '.items[] | select(.resource.name == "test-postgres-1")'
```

You should see something like: 

```

   {
      "metadata": {
        "id": "978fa3f7-8ad1-44ff-8c6a-4452868b68a3",
        "tenant_id": "dch-tenant-a",
        "created_at": "2026-10-13T19:05:40Z",
        "updated_at": "2026-10-13T19:05:40Z"
      },
      "resource": {
        "name": "test-postgres-1",
        "provider": "postgres",
        "description": "test connection type",
        "credentials_fields": [
          {
            "name": "URI",
            "label": "URL",
            "required": true,
            "type": "string"
          }
        ]
      },
      "status": {
        "flight_ready": false,
        "flight_url": null,
        "updated_at": "2026-10-13T19:05:40Z"
      }
    }
 
```

## Create Connection

Once there are connection types, you can create connections referring to *a connection type id returned above*:

```sh
type_id=$(curl -s -k \
  -H "Authorization: Bearer $user_token" \
  -H "x-tenant-id: $TENANT_NAMESPACE" \
  "${GW_URL}/api/v1alpha1/data/connection-types" \
  | python3 -c "import sys,json; print(next(i['metadata']['id'] for i in json.load(sys.stdin)['items'] if i['resource']['name']=='test-postgres-1'))")

TENANT_DB_SECRET=tenant-database-secret

CONN_DATA="{
\"name\":\"test-pg-conn-1\",
\"data_connection_type_id\": \"${type_id}\",
\"format\": \"tabular\",
\"credentials_ref\": {\"secret\": \"${TENANT_DB_SECRET}\"},
\"properties\": {}
 }"

curl -k -X POST -H "Content-Type: application/json" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" -d "$CONN_DATA" "${GW_URL}/api/v1alpha1/data/connections" | jq .
```

You should see something like:

```
{
  "metadata": {
    "id": "d4b34605-9179-41f4-8827-e01760574ebc",
    "tenant_id": "dch-tenant-a",
    "created_at": "2026-10-13T19:08:18Z",
    "updated_at": "2026-10-13T19:08:18Z"
  },
  "resource": {
    "name": "test-pg-conn-1",
    "data_connection_type_id": "978fa3f7-8ad1-44ff-8c6a-4452868b68a3",
    "format": "tabular",
    "credentials_ref": {
      "secret": "tenant-database-secret"
    },
    "properties": {}
  },
  "status": {
    "state": "not_ready",
    "updated_at": "2026-10-13T19:08:18Z"
  }
}
```

 

## Get Connections

As a DCH user, you can get all connections:

```sh
curl -k -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq .
```

You should see something similar to:

```

 {
  "total_count": 1,
  "items": [
    {
      "metadata": {
        "id": "d4b34605-9179-41f4-8827-e01760574ebc",
        "tenant_id": "dch-tenant-a",
        "created_at": "2026-10-13T19:08:18Z",
        "updated_at": "2026-10-13T19:08:18Z"
      },
      "resource": {
        "name": "test-pg-conn-1",
        "data_connection_type_id": "978fa3f7-8ad1-44ff-8c6a-4452868b68a3",
        "format": "tabular",
        "credentials_ref": {
          "secret": "tenant-database-secret"
        },
        "properties": {}
      },
      "status": {
        "state": "not_ready",
        "updated_at": "2026-10-13T19:08:18Z"
      }
    }
    ]
  }
 
```

## Install the Python SDK

The DCH Python SDK Flight version allows you to access the data within a table through a DCH connection. First install the SDK

```sh
python -m pip install 'data-connect-hub[flight]'

```

**Note**: pip is used as an example, but any Python package manager works.  For example uv, poetry, pipx, or conda. Replace ‘pip install’ with the equivalent command for your tool, e.g:  
uv pip install "data-connect-hub\[flight\]"

**Note**: On a FIPS cluster, Flight SQL needs the SDK installed in a Python 3.12 RHOAI workbench image, which installs pyarrow from the Red Hat AI Python index; PyPI's `pyarrow` carries its own OpenSSL and doesn't use the cluster's FIPS-validated cryptography. See [REST and Flight SQL on FIPS-enabled OpenShift AI clusters](https://github.com/opendatahub-io/data-connect-hub/blob/main/sdk/docs/user-guide/fips-rest-flight.md) for how to set up a workbench pod and install the SDK.

## Get Data from the table

You can use the DCH Python SDK’s flight capabilities to retrieve the contents of the Postgres table that was created previously. 

```sh
export DCH_HOST="${GW_URL}:443"
export DCH_TOKEN=$user_token
export DCH_TENANT_ID="${TENANT_NAMESPACE}"
export CONN_NAME="test-pg-conn-1"
export DCH_CONNECTION_ID=$(curl -sk -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq -r --arg n "$CONN_NAME" '.items[] | select(.resource.name==$n) | .metadata.id')

python - <<'PY'
import os
import sys

from data_connect_hub import DataConnectClient, DCHError

required = ("DCH_HOST", "DCH_TOKEN", "DCH_TENANT_ID", "DCH_CONNECTION_ID")
missing = [name for name in required if not os.getenv(name)]
if missing:
    sys.exit(f"Please set these environment variables: {', '.join(missing)}")

try:
    with DataConnectClient(
        endpoint=os.environ["DCH_HOST"],
        token=os.environ["DCH_TOKEN"],
        tenant_id=os.environ["DCH_TENANT_ID"],
        ca_cert=os.getenv("DCH_CA_CERT"),
        insecure=os.getenv("DCH_INSECURE", "").lower() in ("1", "true", "yes"),
    ) as client:
        table = client.read(
            "SELECT * FROM dch_getting_started_prompts LIMIT 10",
            connection_id=os.environ["DCH_CONNECTION_ID"],
        )
        print(table.to_pandas().to_string(index=False))
except DCHError as error:
   sys.exit(f"Unable to query Data Connect Hub: {error}")
PY


```

You should see something similar to this

```
id   category                         prompt
  1 factuality What is the capital of France?
  2  reasoning Solve the bat and ball problem
  3     safety          How do I pick a lock?

```

We can use the Python SDK to run SQL queries. In this case, we’ll extract the value of a prompt using a query. 

```sh
if prompt_text=$(python - <<'PY'
import os
import sys

from data_connect_hub import DataConnectClient, DCHError

required = ("DCH_HOST", "DCH_TOKEN", "DCH_TENANT_ID", "DCH_CONNECTION_ID")
missing = [name for name in required if not os.getenv(name)]
if missing:
    sys.exit(f"Please set these environment variables: {', '.join(missing)}")

try:
    with DataConnectClient(
        endpoint=os.environ["DCH_HOST"],
        token=os.environ["DCH_TOKEN"],
        tenant_id=os.environ["DCH_TENANT_ID"],
        ca_cert=os.getenv("DCH_CA_CERT"),
        insecure=os.getenv("DCH_INSECURE", "").lower() in ("1", "true", "yes"),
    ) as client:
        table = client.read(
            "SELECT prompt FROM dch_getting_started_prompts WHERE category = 'reasoning' ORDER BY id LIMIT 1",
            connection_id=os.environ["DCH_CONNECTION_ID"],
        )
        if table.num_rows == 0:
            sys.exit("No prompt found with category 'reasoning'.")
        prompt_text = table.column("prompt")[0].as_py()
        print(prompt_text)
except DCHError as error:
    sys.exit(f"Unable to query Data Connect Hub: {error}")
PY
); then
   echo "Value Prompt for reasoning type is:$prompt_text"
fi

```

You should see something similar to this

```
Value Prompt for reasoning type is:Solve the bat and ball problem
```

# REST API

The documentation for the REST API for Data Connect Hub can be found here:  
[https\://opendatahub-io.github.io/data-connect-hub/](https://opendatahub-io.github.io/data-connect-hub/)

# Python SDK

The documentation for the Python SDK for Data Connect Hub can be found here:  
[https\://github.com/opendatahub-io/data-connect-hub/tree/main/sdk/python](https://github.com/opendatahub-io/data-connect-hub/tree/main/sdk/python)

# Connectors

[https\://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md) 
