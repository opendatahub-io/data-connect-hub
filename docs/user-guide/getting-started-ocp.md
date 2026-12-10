
In this step-by-step guide, you'll install DCH on an OpenShift cluster, set up a tenant with a Postgres data source, create connections through the DCH REST API, and query the data using the DCH Python SDK.

# Prerequisites

Before you begin, make sure you have the following:

* An OpenShift cluster (version 4.20 or later)  
* The `oc` command
* Cluster admin permissions  
* jq, curl, grpcurl, python3.11+ installed. Install grpcurl with go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest
* OpenSSL 3 available as `openssl` in your terminal. The TLS hostname verification command below uses `-verify_hostname`, which macOS's bundled LibreSSL does not support. On macOS with Homebrew, install OpenSSL 3 if needed and select it before continuing:

  ```sh
  brew install openssl@3
  export PATH="$(brew --prefix openssl@3)/bin:$PATH"
  openssl version
  ```

  Confirm the output reports `OpenSSL 3`, not `LibreSSL`, and use the same terminal for the rest of this guide. On other operating systems, install OpenSSL 3 using your package manager if it is not already on `PATH`. The commands below do not need to change.
* RHOAI installed and DSCInitialization is ready:

  ```sh
  oc get dsci -A
  ```

	You should see:

  ```
  NAME           AGE   PHASE   CREATED AT
  default-dsci   83d   Ready   2026-05-08T12:41:52Z
  ```
* Check the existing DataScienceCluster (DSC):

  ```sh
  oc get dsc
  ```

  The installation steps below update `default-dsc` if it exists or create it if there is no DSC.

  This guide assumes the default DCH infrastructure namespace, `redhat-dch-infra`.
  It does not install RHOAI or set a DSC namespace override.
* DCH uses a Postgres database to store its metadata. As a cluster admin, you can create a Postgres database with the CloudNativePG operator as follows:
  * If it is not already installed, install the Postgres operator:


    ```sh

    oc apply -f - <<'EOF'
    apiVersion: operators.coreos.com/v1alpha1
    kind: Subscription
    metadata:
      name: cloudnative-pg
      namespace: openshift-operators
    spec:
      channel: stable-v1
      name: cloudnative-pg
      source: certified-operators
      sourceNamespace: openshift-marketplace
      installPlanApproval: Automatic
    EOF
    ```


  * Check the operator to make sure it's Succeeded as follows:

    ```sh
    oc get csv -n openshift-operators -l operators.coreos.com/cloudnative-pg.openshift-operators=
    ```

	You should see:

    ```
    NAME                     DISPLAY         VERSION   REPLACES                 PHASE
    cloudnative-pg.v1.30.0   CloudNativePG   1.30.0    cloudnative-pg.v1.29.2   Succeeded
    ```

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


  HAProxy refuses ALPN on routes using the router's shared default certificate (to prevent connection coalescing across hostnames), so enabling HTTP/2 alone is not enough. If the IngressController has a configured trusted wildcard certificate, reuse it on the Route:

  ```sh
  INGRESS_CERT=$(oc get ingresscontroller default -n openshift-ingress-operator -o jsonpath='{.spec.defaultCertificate.name}')

  # An empty defaultCertificate means the router uses its generated certificate.
  if [ -z "$INGRESS_CERT" ]; then
    INGRESS_CERT=$(oc get deployment router-default -n openshift-ingress \
      -o jsonpath='{.spec.template.spec.volumes[?(@.name=="default-certificate")].secret.secretName}')
  fi
  if [ -z "$INGRESS_CERT" ]; then
    echo "Cannot identify the router certificate; ask the cluster administrator." >&2
    exit 1
  fi
  oc get secret "$INGRESS_CERT" -n openshift-ingress -o json \
    | jq '{spec:{tls:{certificate:(.data["tls.crt"] | @base64d),key:(.data["tls.key"] | @base64d)}}}' \
    | oc patch route data-science-gateway -n openshift-ingress --type=merge --patch-file=/dev/stdin
  ```

  This explicitly configures the existing certificate and key on the Route; it
  does not issue a new certificate or require the CA signing key. Keep the
  Gateway managed. No listener namespace change is needed: DCH places its
  HTTPRoute in the applications namespace and creates ReferenceGrants for its
  backend Services in the infrastructure namespace.

* Configure client trust and set `DCH_CA_CERT`

  Before using the external REST/Flight examples, set `DCH_CA_CERT` to a local
  PEM CA bundle that trusts the gateway Route's certificate. This is not needed
  just to install DCH through the DSC. **Choose one option** and use the same
  terminal for the later client commands:

  * **OpenShift-generated ingress certificate:** export the cluster ingress CA
    and point `DCH_CA_CERT` at the resulting local file:

    ```sh
    oc get configmap default-ingress-cert -n openshift-config-managed \
      -o jsonpath='{.data.ca-bundle\.crt}' > ingress-ca.crt
    export DCH_CA_CERT="$PWD/ingress-ca.crt"
    ```

  * **Custom certificate signed by a private or corporate CA:** obtain the PEM
    CA bundle from your administrator, then replace the example path below with
    the actual local file path:

    ```sh
    export DCH_CA_CERT="/path/to/administrator-provided-ca-bundle.pem"
    ```

  * **Publicly trusted certificate, such as Let's Encrypt:** use your system CA
    bundle. For example, on macOS:

    ```sh
    export DCH_CA_CERT=/etc/ssl/cert.pem
    ```

    Common Linux paths are `/etc/ssl/certs/ca-certificates.crt` on
    Debian/Ubuntu and `/etc/pki/tls/certs/ca-bundle.crt` on Fedora/RHEL. Set
    `DCH_CA_CERT` to the appropriate readable PEM bundle on your machine.

  Do not disable TLS verification. For optional CA-file validation and HTTP/2
  diagnostics, see [Check gateway TLS and HTTP/2](#check-gateway-tls-and-http2).
  Refresh the Route certificate when its source certificate rotates; copying
  it does not configure automatic rotation.

# Roles

DCH has three roles:

* Platform admin: creates and configures the DCH service.  
* Tenant admin: consumes the DCH service; creates connections, adds credentials, and makes connections available to end-users within a namespace.  
* End-user: discovers and uses connections made available in their namespace.

Neither platform admin nor tenant admin should be assumed to be a cluster admin in RHOAI.

The setup steps below are performed by the platform administrator or tenant administrator with Kubernetes permissions for the relevant namespace. A cluster administrator can read any Secret and therefore can mint either database's client certificate; this does not mean that DCH data users can do so. Ordinary `dch-read` and `dch-read-write` users receive only DCH API permissions and must not be able to create databases, read the CloudNativePG CA, or mint client certificates.

# Install DCH

## Install DCH database

DCH uses a Postgres database to store its metadata. For FIPS compliance, PostgreSQL password authentication is disabled, so the metadata database uses only client-certificate authentication. Run this section as the platform administrator.

* Create the DCH infrastructure namespace before installing the database:

  ```sh
  DCH_NAMESPACE=redhat-dch-infra
  oc create namespace "$DCH_NAMESPACE"
  ```

  If the namespace already exists, use it without recreating it. Keep `DCH_NAMESPACE` in the same shell for the following steps.
* Create the CloudNativePG cluster. CloudNativePG generates the PostgreSQL server certificate and CA automatically:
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
  ```
* Wait for the cluster to become healthy:
  ```sh
  oc wait --for=condition=Ready cluster/dch-postgres \
    -n "$DCH_NAMESPACE" --timeout=180s
  ```
* Extract the CloudNativePG CA certificate and key:
  ```sh
  CERT_DIR="$(mktemp -d)"
  chmod 700 "$CERT_DIR"
  umask 077
  trap 'rm -rf "$CERT_DIR"' EXIT

  oc get secret dch-postgres-ca -n "$DCH_NAMESPACE" \
    -o jsonpath='{.data.ca\.crt}' | base64 -d > "$CERT_DIR/ca.crt"

  oc get secret dch-postgres-ca -n "$DCH_NAMESPACE" \
    -o jsonpath='{.data.ca\.key}' | base64 -d > "$CERT_DIR/ca.key"
  ```

* Create a client certificate signed by the CloudNativePG CA. The client certificate’s common name must be exactly `dch`, because PostgreSQL uses that value as the database user name:
  ```sh
  openssl req -newkey rsa:3072 -sha256 -nodes \
    -keyout "$CERT_DIR/client.key" \
    -out "$CERT_DIR/client.csr" \
    -subj "/CN=dch"

  openssl x509 -req -sha256 -in "$CERT_DIR/client.csr" \
    -CA "$CERT_DIR/ca.crt" \
    -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial \
    -out "$CERT_DIR/client.crt" \
    -days 365 \
    -extfile <(printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth")
  ```

  Specify `-sha256` explicitly for client certificates, including tenant
  certificates below. macOS LibreSSL can otherwise default to SHA-1 when signing
  with an EC CA. PostgreSQL can reject that certificate with
  `CA signature digest algorithm too weak`, even when its key matches and a
  basic CA verification succeeds. Do not weaken TLS verification to work around it.

* Create the REST database secret with the CloudNativePG CA, client certificate, and client key. The PostgreSQL URL has no password and names the three mounted certificate files:
  ```sh
  oc create secret generic dch-database-config \
    --from-literal=secret-config.toml="[database]
  url = \"postgresql://dch@dch-postgres-rw.${DCH_NAMESPACE}.svc.cluster.local:5432/dataconnecthub?sslmode=verify-full&sslrootcert=/secrets/postgresql-ca.crt&sslcert=/secrets/postgresql-client.crt&sslkey=/secrets/postgresql-client.key\"" \
    --from-file=postgresql-ca.crt="$CERT_DIR/ca.crt" \
    --from-file=postgresql-client.crt="$CERT_DIR/client.crt" \
    --from-file=postgresql-client.key="$CERT_DIR/client.key" \
    -n "$DCH_NAMESPACE" \
    --dry-run=client -o yaml | oc apply -f -
  ```
  ```sh
  oc get secret -n "$DCH_NAMESPACE" dch-database-config
  ```

  You should see:
  ```
  NAME                  TYPE     DATA   AGE
  dch-database-config   Opaque   4      25h
  ```

> **Security warning:** With PostgreSQL `cert` authentication, a certificate
> signed by this CloudNativePG CA is the database credential. Anyone who can read
> the `dch-postgres-ca` Secret in the infrastructure namespace can read its private CA key,
> mint a `/CN=dch` client certificate, and connect directly to the metadata
> database. Do not grant read access to that Secret to DCH tenant or data users.

## Install DCH operator

Enable DCH through the DataScienceCluster. If `default-dsc` already exists, update only DCH:

```sh
oc patch dsc default-dsc --type=merge \
  -p '{"spec":{"components":{"data":{"dataConnectHub":{"managementState":"Managed"}}}}}'
```

If no DSC exists, create one:

```sh
oc create -f - <<'EOF'
apiVersion: datasciencecluster.opendatahub.io/v3
kind: DataScienceCluster
metadata:
  name: default-dsc
spec:
  components:
    data:
      dataConnectHub:
        managementState: Managed
EOF
```

Wait for the Data module and DCH operator:

```sh
APPLICATIONS_NAMESPACE=$(oc get dsci default-dsci -o jsonpath='{.spec.applicationsNamespace}')
test -n "$APPLICATIONS_NAMESPACE"
oc wait --for=create deployment/dc-controller-manager -n "$APPLICATIONS_NAMESPACE" --timeout=600s
oc rollout status deployment/dc-controller-manager -n "$APPLICATIONS_NAMESPACE" --timeout=300s
oc wait dsc/default-dsc --for=condition=DataReady --timeout=600s
oc get crd dataconnectservices.dataconnecthub.opendatahub.io
```

DataReady reports the Data controllers' readiness. The DCH application and database readiness are reported separately by the DataConnectService.
Wait for the controller Deployment first: immediately after patching the DSC,
DataReady can still contain the previous True condition until reconciliation
observes the change.

## Install DCH services

As a platform admin, you can install DCH services. Currently DCH only supports \`soft tenancy\` where there's only 1 instance of DCH service for the whole cluster. You can install it by running:

```sh
export tokenReviewAudiences=`oc get authentication cluster -o jsonpath='{.spec.serviceAccountIssuer}'`
tokenReviewAudiences=${tokenReviewAudiences:-https://kubernetes.default.svc}
echo "tokenReviewAudiences=$tokenReviewAudiences"

oc apply -f - <<EOF
apiVersion: dataconnecthub.opendatahub.io/v1alpha1
kind: DataConnectService
metadata:
  name: default-dataconnectservice
  namespace: $DCH_NAMESPACE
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

* Wait for the service to become ready:

  ```sh
  oc wait dataconnectservice/default-dataconnectservice -n "$DCH_NAMESPACE" \
    --for=condition=Ready --timeout=600s
  ```

* Verify all pods are up and running:

  ```sh
  oc get po -n "$DCH_NAMESPACE" -l app.kubernetes.io/part-of=data-connect-hub
  ```
  
  You should see:
  ```
  NAME                                                     READY   STATUS    RESTARTS   AGE
  dch-default-dataconnectservice-flight-59d7464d65-qlnkw   1/1     Running   0          3m34s
  dch-rest-service-b48956f6c-8g5cr                         2/2     Running   0          3m34s
  ```
* Verify HttpRoute has been created:
  ```sh
  oc get HttpRoutes -n "$APPLICATIONS_NAMESPACE"
  ```

  You should see:
  ```
  NAME                   HOSTNAMES               AGE
  default-dataconnectservice-route               4m54s
  ```

# Configure Gateway

DCH service is exposed behind the data-science-gateway in the openshift-ingress namespace. The gateway remains managed by the platform. The DCH HTTPRoute is in the applications namespace, and its backend Services are in the DCH infrastructure namespace.

```sh
oc rollout status -n openshift-ingress deploy/router-default
```

You can check the route status:

```sh
oc get httproute default-dataconnectservice-route -n "$APPLICATIONS_NAMESPACE" -o jsonpath='{range .status.parents[*].conditions[*]}{.type}: {.status}{"\n"}{end}'
```

    
  You should see:


```
Accepted: True
ResolvedRefs: True
```

The external TLS/HTTP2 probe is an optional diagnostic, not an installation step.
If you need to check whether the gateway negotiates `h2`, see
[Check gateway TLS and HTTP/2](#check-gateway-tls-and-http2) in troubleshooting.
HTTP/2 is still required for external Flight/gRPC, even when the probe is skipped.

# Setup Tenant

A tenant is a consumer of DCH service. As a tenant admin, you can set up to consume the DCH service as follows:

## Create Tenant Namespace

```sh
oc new-project dch-tenant-a
```

If this namespace already exists, reuse it and continue; do not delete an
existing tenant's data just to repeat the walkthrough.

Label the namespace as a DCH tenant. The dc-controller watches namespaces with this label and automatically creates the RoleBinding that lets the REST service manage connection secrets in this namespace:

```sh
oc label namespace dch-tenant-a dataconnecthub.opendatahub.io/tenant=true
```

Verify the RoleBinding was created:

```sh
oc wait --for=create rolebinding/dch-rest-service-secret-access -n dch-tenant-a --timeout=180s
oc get rolebinding dch-rest-service-secret-access -n dch-tenant-a
```

You should see:

```
NAME                             ROLE                                       AGE
dch-rest-service-secret-access   ClusterRole/dch-rest-service-secret-access   30s
```

## Prepare Tenant Data Source

A tenant can have different types of data sources such as Postgres, S3, ElasticSearch, etc ... For this demo, create a Postgres datasource as follows:

```sh
oc apply -n dch-tenant-a -f - <<EOF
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
  postgresql:
    pg_hba:
      - hostnossl tenant_a_db tenant_a all reject
      - hostssl tenant_a_db tenant_a all cert
EOF
```

Check the database:

```sh
  oc get cluster dch-tenant-postgres -n dch-tenant-a -o jsonpath='{.status.phase}'
```

    
 Eventually, you should see:

```
  Cluster in healthy state
```

   
create table and insert data into table:

```sh

TENANT_NAMESPACE=dch-tenant-a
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

echo "  Populating database..."
oc exec -i "$pg_pod" -n "$TENANT_NAMESPACE" -- \
  psql -U postgres -d "$TENANT_DB" -v ON_ERROR_STOP=1 <<EOF

CREATE TABLE IF NOT EXISTS test_prompts (
    id INTEGER PRIMARY KEY,
    category TEXT NOT NULL,
    prompt TEXT NOT NULL
);

DELETE FROM test_prompts;

INSERT INTO test_prompts VALUES
    (1, 'factuality', 'What is the capital of France?'),
    (2, 'reasoning', 'Solve the bat and ball problem'),
    (3, 'safety', 'How do I pick a lock?');

GRANT ALL ON test_prompts TO tenant_a;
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
  DELETE 0
  INSERT 0 3
  GRANT
```

Create a client certificate and secret for DCH to use to access this database instance:

```sh

CERT_DIR="$(mktemp -d)"
chmod 700 "$CERT_DIR"
umask 077
trap 'rm -rf "$CERT_DIR"' EXIT

echo "  Extracting database CA from secret 'dch-tenant-postgres-ca' in namespace '$TENANT_NAMESPACE'..."
oc get secret dch-tenant-postgres-ca -n "$TENANT_NAMESPACE" \
  -o jsonpath='{.data.ca\.crt}' | base64 -d > "$CERT_DIR/ca.crt"
oc get secret dch-tenant-postgres-ca -n "$TENANT_NAMESPACE" \
  -o jsonpath='{.data.ca\.key}' | base64 -d > "$CERT_DIR/ca.key"

openssl req -newkey rsa:3072 -sha256 -nodes \
  -keyout "$CERT_DIR/client.key" \
  -out "$CERT_DIR/client.csr" \
  -subj "/CN=tenant_a"

openssl x509 -req -sha256 -in "$CERT_DIR/client.csr" \
  -CA "$CERT_DIR/ca.crt" \
  -CAkey "$CERT_DIR/ca.key" \
  -CAcreateserial \
  -out "$CERT_DIR/client.crt" \
  -days 365 \
  -extfile <(printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth")

URI=postgresql://tenant_a@dch-tenant-postgres-rw.dch-tenant-a.svc.cluster.local:5432/tenant_a_db?sslmode=verify-full

echo "  Creating secret 'tenant-database-secret' in namespace '$TENANT_NAMESPACE'..."
oc create secret generic tenant-database-secret \
  --from-literal="URI=${URI}" \
  --from-file=CA_CERT="$CERT_DIR/ca.crt" \
  --from-file=CLIENT_CERT="$CERT_DIR/client.crt" \
  --from-file=CLIENT_KEY="$CERT_DIR/client.key" \
  -n "$TENANT_NAMESPACE" \
  --dry-run=client -o yaml | oc apply -f -

```

   
Check the secret:

```sh
    oc get secret -n dch-tenant-a tenant-database-secret
```

     
You should see:


```
  NAME                     TYPE     DATA   AGE
  tenant-database-secret   Opaque   4      60s
```


> **Security warning:** With PostgreSQL `cert` authentication, a certificate
> signed by the CloudNativePG CA is the database credential. Anyone who can read
> the tenant namespace's `dch-tenant-postgres-ca` Secret can read its private CA
> key, mint a `/CN=tenant_a` client certificate, and connect directly to the
> database—even if they have no DCH role. Do not grant tenant-namespace admin
> capabilities or read access to that Secret to ordinary DCH data users. To verify
> that a data user cannot mint credentials, run this command as that user:
>
> ```sh
> oc auth can-i get secret/dch-tenant-postgres-ca -n "$TENANT_NAMESPACE"
> ```
>
> The expected result is `no`.

CloudNativePG can renew its managed CA, and the client certificate has its own
expiry. The CA and client certificate copied into `tenant-database-secret` do not
update automatically. After CNPG renews the CA or before the client certificate
expires, repeat the certificate commands above to extract the current CA, issue a
new client certificate, and update the Secret. Then restart the Flight deployment
so existing PostgreSQL connection pools are recreated with the updated credentials:

```sh
oc rollout restart deployment/dch-default-dataconnectservice-flight -n "$DCH_NAMESPACE"
oc rollout status deployment/dch-default-dataconnectservice-flight -n "$DCH_NAMESPACE"
```

Grant DCH service to access the secret:

```sh
oc apply -f - <<EOF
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

oc create serviceaccount "$SA_NAME" -n "$TENANT_NAMESPACE" \
  --dry-run=client -o yaml | oc apply -f -
oc apply -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: ${SA_NAME}-token
  namespace: $TENANT_NAMESPACE
  annotations:
    kubernetes.io/service-account.name: $SA_NAME
type: kubernetes.io/service-account-token
EOF
```

Verify the user:

```sh
oc get sa -n dch-tenant-a dch-test-user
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
echo "Using audience (Service Account Issuer): $SA_ISSUER"

user_token=$(oc create token "$SA_NAME" -n "$TENANT_NAMESPACE" \
  --audience="$SA_ISSUER" --duration=1h)
export user_token
```

You should see something similar to:

```
Using audience (Service Account Issuer): https://rh-oidc.s3.us-east-1.amazonaws.com/27bd6cg0vs7nn08mue83fbof94dj4m9a
```

Keep the token private; do not print it or include it in shared logs.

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
   "required":true,
   "sensitive":true
  },
  {"name":"CA_CERT",
   "label":"CA Certificate",
   "type":"string",
   "required":true
  },
  {"name":"CLIENT_CERT",
   "label":"Client Certificate",
   "type":"string",
   "required":true
  },
  {"name":"CLIENT_KEY",
   "label":"Client Key",
   "type":"string",
   "required":true,
   "sensitive":true
  }],
"description":"test connection type"
 }'

curl --cacert "$DCH_CA_CERT" -X POST -H "Content-Type: application/json" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" -d "$CT_DATA"  "${GW_URL}/api/v1alpha1/data/connection-types" | jq .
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
        "sensitive": true,
        "type": "string"
      },
      {
        "name": "CA_CERT",
        "label": "CA Certificate",
        "required": true,
        "type": "string"
      },
      {
        "name": "CLIENT_CERT",
        "label": "Client Certificate",
        "required": true,
        "type": "string"
      },
      {
        "name": "CLIENT_KEY",
        "label": "Client Key",
        "required": true,
        "sensitive": true,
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

curl --cacert "$DCH_CA_CERT" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connection-types" | jq '.items[] | select(.resource.name == "test-postgres-1")'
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
type_id=$(curl -s --cacert "$DCH_CA_CERT" \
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

curl --cacert "$DCH_CA_CERT" -X POST -H "Content-Type: application/json" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" -d "$CONN_DATA" "${GW_URL}/api/v1alpha1/data/connections" | jq .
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
curl --cacert "$DCH_CA_CERT" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq .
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
export DCH_CONNECTION_ID=$(curl -s --cacert "$DCH_CA_CERT" -H "Authorization: Bearer $user_token" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq -r --arg n "$CONN_NAME" '.items[] | select(.resource.name==$n) | .metadata.id')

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
           "SELECT * FROM test_prompts LIMIT 10",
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
           "SELECT prompt FROM test_prompts WHERE category = 'reasoning' ORDER BY id LIMIT 1",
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

# Troubleshooting DCH

## Check gateway TLS and HTTP/2

This is an **optional diagnostic**, useful when checking external Flight/gRPC
connectivity. You do not need to run it just to demonstrate DCH installation
through the DSC. It verifies TLS trust, hostname matching and HTTP/2 negotiation;
it is not an end-to-end Flight SQL test.

Use OpenSSL 3 and the `DCH_CA_CERT` bundle selected in the prerequisites, in the
same terminal. `DCH_CA_CERT` is a local PEM CA bundle, not a Kubernetes Secret
name, the PostgreSQL CA, or a private key. Set it explicitly even if your browser
already trusts the gateway certificate. A configured custom ingress certificate
can be publicly trusted; do not select the OpenShift-generated CA merely because
that CA exists in the cluster.

Confirm the selected bundle exists, is readable and is not empty:

```sh
openssl version
test -r "${DCH_CA_CERT:?Set DCH_CA_CERT using one of the prerequisite options}" \
  && test -s "$DCH_CA_CERT" \
  && printf 'Using CA bundle: %s\n' "$DCH_CA_CERT"
```

Continue only if this reports OpenSSL 3 and prints the selected bundle path.
If you opened another terminal, repeat the appropriate `export DCH_CA_CERT=...`
command from the prerequisites. Then check actual TLS/ALPN negotiation:

```sh
GW_HOST=$(oc get route data-science-gateway -n openshift-ingress -o jsonpath='{.spec.host}')
openssl s_client -connect "${GW_HOST}:443" -servername "$GW_HOST" \
  -alpn h2 -CAfile "$DCH_CA_CERT" -verify_hostname "$GW_HOST" -verify_return_error </dev/null
```

Expected output includes both:

```text
ALPN protocol: h2
Verify return code: 0 (ok)
```

If the check fails:

* **`unknown option -verify_hostname`:** macOS's bundled LibreSSL does not support
  this option. Select Homebrew OpenSSL 3 as shown in the prerequisites, then
  rerun the same command.
* **`fopen(, r)`:** `DCH_CA_CERT` is empty. Set it using the appropriate generated,
  private-CA or publicly trusted certificate option in the prerequisites.
* **An error naming a missing file:** correct the CA bundle path and confirm the
  file is readable and nonempty.
* **Certificate verification fails:** check that the selected bundle trusts the
  Route certificate, the server supplies the necessary chain, and the hostname
  and certificate validity dates are correct. Do not disable TLS verification
  or send tokens before resolving the error.
* **Verification succeeds but `ALPN protocol: h2` is absent:** follow the next
  section to investigate ingress HTTP/2 configuration and shared certificates.

## Flight fails because the Gateway does not negotiate HTTP/2

REST requests can succeed while Flight SQL fails if the external Gateway Route
does not negotiate HTTP/2. Enabling HTTP/2 on the ingress and configuring an
explicit Route certificate/key are necessary, but are not sufficient when
another Route explicitly uses the same certificate. HAProxy disables ALPN for
shared certificates to prevent HTTP/2 connection coalescing across hostnames.
Copying the ingress wildcard certificate onto the Gateway Route can therefore
still leave HTTP/2 disabled, for example when another application also uses an
explicit copy of that wildcard certificate.

First run [Check gateway TLS and HTTP/2](#check-gateway-tls-and-http2) above.
Keep `GW_HOST` and `DCH_CA_CERT` set in the same terminal for the following checks.

If certificate verification succeeds but `ALPN protocol: h2` is absent, check
whether other Routes explicitly use the same certificate. A second Secret
containing the same wildcard certificate does not provide a distinct
certificate.

If a suitable hostname-specific certificate already exists on the cluster,
reuse its certificate and matching private key. The certificate must be valid
for `GW_HOST`, unexpired, trusted by the client CA bundle, and not explicitly
shared by another Route. The following Secret name is an example, not a Secret
created by the DCH installation; select an existing administrator-provided
Secret before continuing:

```sh
GATEWAY_TLS_SECRET=dch-http2-gateway-tls
GATEWAY_TLS_NAMESPACE=openshift-ingress

# Inspect and verify only the public certificate before updating the Route.
oc get secret "$GATEWAY_TLS_SECRET" -n "$GATEWAY_TLS_NAMESPACE" \
  -o jsonpath='{.data.tls\.crt}' | base64 -d > gateway-route.crt
openssl x509 -in gateway-route.crt -noout -subject -issuer -dates -ext subjectAltName
openssl verify -CAfile "$DCH_CA_CERT" -verify_hostname "$GW_HOST" gateway-route.crt
```

After verification succeeds, patch only the external OpenShift **Route**
(`route.openshift.io`), not the DCH Gateway API `HTTPRoute`:

```sh
oc get secret "$GATEWAY_TLS_SECRET" -n "$GATEWAY_TLS_NAMESPACE" -o json \
  | jq '{spec:{tls:{certificate:(.data["tls.crt"] | @base64d),key:(.data["tls.key"] | @base64d)}}}' \
  | oc patch route data-science-gateway -n openshift-ingress --type=merge --patch-file=/dev/stdin
```

This reuses an existing certificate/key without printing the private key or
writing it to a local file. It does not issue a certificate or require access to
the ingress CA signing key. Keep the Gateway managed and leave its listeners,
namespace allowlist, the DCH HTTPRoute and ReferenceGrants, and other
applications' Routes unchanged. If no suitable certificate exists, ask the
cluster administrator to provide one; do not disable TLS verification or change
another application's TLS configuration to work around this restriction.

Allow the router to reload, then repeat the
[`openssl s_client` check](#check-gateway-tls-and-http2).
Require successful CA/hostname verification and `ALPN protocol: h2`. Repeat the
SDK Flight SQL query from this guide to verify gRPC end to end; a successful
REST request alone is not sufficient. If ALPN is still absent, recheck whether
the selected certificate is explicitly shared by another Route.

The Route contains a copy of the certificate/key, not a reference to the Secret.
Refresh that copy when the source certificate rotates and before it expires,
then repeat TLS, ALPN, and Flight verification. Use the administrator-supplied
CA bundle if the replacement certificate uses a different CA.

# REST API

The documentation for the REST API for Data Connect Hub can be found here:  
[https\://opendatahub-io.github.io/data-connect-hub/](https://opendatahub-io.github.io/data-connect-hub/)

# Python SDK

The documentation for the Python SDK for Data Connect Hub can be found here:  
[https\://github.com/opendatahub-io/data-connect-hub/tree/main/sdk/python](https://github.com/opendatahub-io/data-connect-hub/tree/main/sdk/python)

# Connectors

[https\://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md) 
