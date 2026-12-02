# Getting started with Data Connect Hub on Red Hat OpenShift AI

Data Connect Hub (DCH) provides tenant-scoped connections to data sources through REST and Arrow Flight SQL. RHOAI supplies the DCH controller and custom resource definitions through its Data module. A platform administrator configures the metadata database and creates the shared `DataConnectService`; tenant administrators then configure data sources and access.

## Prerequisites

- OpenShift 4.20 or later with RHOAI installed and its Data module available.
- A Ready `DSCInitialization` resource and a platform-managed `data-science-gateway`.
- CloudNativePG installed through an approved catalog, or an administrator-provided PostgreSQL database with equivalent TLS/client-certificate configuration.
- `oc`, `jq`, `curl`, `openssl`, and Python 3.11 or later.
- Platform administrator access for the DSC, gateway, certificates and shared database steps; tenant administrator access for namespace-local configuration. End users do not need cluster administrator access.

Verify the platform and existing database operator:

```sh
oc get dsci
oc get csv -A | grep cloudnative-pg
```

Do not create a duplicate CNPG subscription if it is already installed. Keep credentials, private keys and tokens out of console output and source control.

## 1. Enable the Data capabilities

Run commands in order and stop on errors. Keep these variables in the same shell session. RHOAI defaults the DCH infrastructure namespace to `redhat-dch-infra` when it is omitted from the DSC. If DCH already uses a custom infrastructure namespace, set `DCH_NAMESPACE` to that namespace instead. To use a different namespace for a new or Removed capability, set it in the DSC before enabling DCH; do not move a Managed application.

```sh
export DCH_NAMESPACE=redhat-dch-infra
export DCH_ROUTE_NAMESPACE=redhat-ods-applications
set -o pipefail
umask 077
export WORK_DIR="$(mktemp -d)"
```

On an existing DSC, enable Feature Store, Data Registry and DCH without replacing other component settings:

```sh
oc patch dsc default-dsc --type=merge \
  -p '{"spec":{"components":{"data":{"featureStore":{"managementState":"Managed"},"dataRegistry":{"managementState":"Managed"},"dataConnectHub":{"managementState":"Managed"}}}}}'
```

If no DSC exists, create this minimal configuration instead:

```sh
oc create -f - <<'YAML'
apiVersion: datasciencecluster.opendatahub.io/v3
kind: DataScienceCluster
metadata:
  name: default-dsc
spec:
  components:
    data:
      featureStore:
        managementState: Managed
      dataRegistry:
        managementState: Managed
      dataConnectHub:
        managementState: Managed
YAML
```

Wait for the Data controllers:

```sh
oc wait --for=condition=DataReady dsc/default-dsc --timeout=10m
oc rollout status deployment/dc-controller-manager -n redhat-ods-applications --timeout=5m
oc rollout status deployment/feast-operator-controller-manager -n redhat-ods-applications --timeout=5m
oc get crd dataconnectservices.dataconnecthub.opendatahub.io
```

`DataReady=True` means the Data controllers are ready. It does **not** mean the DCH application or its database is ready. RHOAI does not automatically create the database or a `DataConnectService` application.

## 2. Configure trusted HTTP/2 access

Flight SQL requires HTTP/2 at the external gateway. A platform administrator must configure ingress and provide a certificate trusted by clients.

On ROSA/OSD, enable HTTP/2 on the IngressController:

```sh
oc annotate ingresscontroller default -n openshift-ingress-operator \
  ingress.operator.openshift.io/default-enable-http2=true --overwrite
```

For other OpenShift installations, follow the cluster's approved ingress configuration procedure. Do not bypass managed-cluster policies.

The gateway Route needs an explicit certificate/key: using the router's shared default certificate can prevent ALPN negotiation even when HTTP/2 is enabled. If permitted, reuse the existing trusted wildcard certificate:

```sh
export GW_HOST="$(oc get route data-science-gateway -n openshift-ingress -o jsonpath='{.spec.host}')"
test -n "$GW_HOST"
export GW_URL="https://${GW_HOST}"
export INGRESS_CERT="$(oc get ingresscontroller default -n openshift-ingress-operator -o jsonpath='{.spec.defaultCertificate.name}')"
test -n "$INGRESS_CERT"
mkdir -m 700 "$WORK_DIR/route-tls"
oc extract "secret/$INGRESS_CERT" -n openshift-ingress \
  --keys=tls.crt,tls.key --to="$WORK_DIR/route-tls"
jq -n --rawfile cert "$WORK_DIR/route-tls/tls.crt" \
  --rawfile key "$WORK_DIR/route-tls/tls.key" \
  '{spec:{tls:{certificate:$cert,key:$key}}}' > "$WORK_DIR/route-tls/patch.json"
oc patch route data-science-gateway -n openshift-ingress --type=merge \
  --patch-file="$WORK_DIR/route-tls/patch.json"
openssl s_client -connect "${GW_HOST}:443" -servername "$GW_HOST" \
  -alpn h2 -verify_return_error </dev/null
```

Require `ALPN protocol: h2` and successful certificate verification. If the named certificate is unavailable or access is restricted, ask the cluster administrator to supply an approved Route certificate. Do not disable TLS verification. For a private CA, configure the client trust store or the appropriate CA bundle explicitly.

Check that the platform-managed Gateway allows the HTTPRoute namespace:

```sh
oc get gateway data-science-gateway -n openshift-ingress \
  -o jsonpath='{.spec.listeners[*].allowedRoutes}{"\n"}'
```

The allowed namespace selector must include `redhat-ods-applications`. Preserve existing entries; do not replace the selector or disable Gateway management.

## 3. Provision the DCH metadata database

The following CNPG example uses client-certificate authentication for the DCH database. PostgreSQL and `dch-database-config` must be in the DCH infrastructure namespace. For production PKI, have the database administrator issue the client certificate rather than sharing CA private keys.

```sh
oc create -n "$DCH_NAMESPACE" -f - <<'YAML'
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
YAML
oc wait --for=condition=Ready cluster.postgresql.cnpg.io/dch-postgres \
  -n "$DCH_NAMESPACE" --timeout=5m
```

Create a SHA-256-signed client certificate with `CN=dch`, matching the PostgreSQL role:

```sh
mkdir -m 700 "$WORK_DIR/metadata-pki"
oc extract secret/dch-postgres-ca -n "$DCH_NAMESPACE" \
  --keys=ca.crt,ca.key --to="$WORK_DIR/metadata-pki"
openssl req -newkey rsa:3072 -nodes \
  -keyout "$WORK_DIR/metadata-pki/client.key" \
  -out "$WORK_DIR/metadata-pki/client.csr" -subj /CN=dch
printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n' > "$WORK_DIR/metadata-pki/client.ext"
openssl x509 -req -sha256 -in "$WORK_DIR/metadata-pki/client.csr" \
  -CA "$WORK_DIR/metadata-pki/ca.crt" -CAkey "$WORK_DIR/metadata-pki/ca.key" \
  -CAcreateserial -out "$WORK_DIR/metadata-pki/client.crt" -days 365 \
  -extfile "$WORK_DIR/metadata-pki/client.ext"
printf '[database]\nurl = "postgresql://dch@dch-postgres-rw.%s.svc.cluster.local:5432/dataconnecthub?sslmode=verify-full&sslrootcert=/secrets/postgresql-ca.crt&sslcert=/secrets/postgresql-client.crt&sslkey=/secrets/postgresql-client.key"\n' "$DCH_NAMESPACE" > "$WORK_DIR/metadata-pki/secret-config.toml"
oc create secret generic dch-database-config -n "$DCH_NAMESPACE" \
  --from-file=secret-config.toml="$WORK_DIR/metadata-pki/secret-config.toml" \
  --from-file=postgresql-ca.crt="$WORK_DIR/metadata-pki/ca.crt" \
  --from-file=postgresql-client.crt="$WORK_DIR/metadata-pki/client.crt" \
  --from-file=postgresql-client.key="$WORK_DIR/metadata-pki/client.key"
```

The Secret has four keys. The certificate paths in the URL are paths inside the service containers, not local workstation paths. Do not print or commit its contents.

## 4. Create the shared DCH service

The platform administrator creates one user-owned `DataConnectService` in the configured infrastructure namespace. Its token audiences must include the audience used by clients. On ROSA, include the cluster service-account issuer.

```sh
export SA_ISSUER="$(oc get authentication cluster -o jsonpath='{.spec.serviceAccountIssuer}')"
export SA_ISSUER="${SA_ISSUER:-https://kubernetes.default.svc}"
jq -n --arg ns "$DCH_NAMESPACE" --arg issuer "$SA_ISSUER" '{
  apiVersion:"dataconnecthub.opendatahub.io/v1alpha1",kind:"DataConnectService",
  metadata:{name:"default-dataconnectservice",namespace:$ns},
  spec:{restService:{},flightService:{},gateway:{name:"data-science-gateway",namespace:"openshift-ingress"},tokenReviewAudiences:(["https://kubernetes.default.svc",$issuer]|unique)}
}' | oc create -f -
oc wait --for=condition=Ready dataconnectservice/default-dataconnectservice \
  -n "$DCH_NAMESPACE" --timeout=10m
oc get httproute default-dataconnectservice-route -n "$DCH_ROUTE_NAMESPACE" \
  -o jsonpath='{range .status.parents[*].conditions[*]}{.type}: {.status}{"\n"}{end}'
```

Require HTTPRoute `Accepted: True` and `ResolvedRefs: True`. REST and Flight run in `DCH_NAMESPACE`; their HTTPRoute runs in `DCH_ROUTE_NAMESPACE` with named-Service ReferenceGrants for cross-namespace backends.

### Check Data and application status

```sh
oc get dsc default-dsc -o 'custom-columns=GEN:.metadata.generation,OBSERVED:.status.observedGeneration,DATAREADY:.status.conditions[?(@.type=="DataReady")].status'
oc get feastoperator default-feastoperator -o 'custom-columns=READY:.status.conditions[?(@.type=="Ready")].status,FS:.spec.capabilities.featureStore.managementState,DR:.spec.capabilities.dataRegistry.managementState,DCH:.spec.capabilities.dataConnectHub.managementState'
oc get dataconnectservice default-dataconnectservice -n "$DCH_NAMESPACE" \
  -o 'custom-columns=PHASE:.status.phase,READY:.status.conditions[?(@.type=="Ready")].status,REASON:.status.conditions[?(@.type=="Ready")].reason,DEGRADED:.status.conditions[?(@.type=="Degraded")].status'
oc get pods -n "$DCH_NAMESPACE"
```

Healthy baseline: all three capabilities Managed, DataReady=True, DCS Ready=True and Degraded=False, with observed generations current. Database/application failures are reported on the DCS; DataReady can remain True while the controllers are healthy.

Changes to `dch-database-config` do not trigger an immediate workload rollout. If REST or Flight has not picked up updated database settings, a platform administrator can restart the workloads and check their rollouts and DCS status:

```sh
oc rollout restart deployment/dch-rest-service \
  deployment/dch-default-dataconnectservice-flight -n "$DCH_NAMESPACE"
oc rollout status deployment/dch-rest-service -n "$DCH_NAMESPACE" --timeout=5m
oc rollout status deployment/dch-default-dataconnectservice-flight -n "$DCH_NAMESPACE" --timeout=5m
oc wait --for=condition=Ready dataconnectservice/default-dataconnectservice \
  -n "$DCH_NAMESPACE" --timeout=5m
```

## 5. Configure a tenant and sample data source

A tenant is a namespace whose users share DCH connections. Use a fresh namespace for this example; if `dch-tenant-a` already contains data, choose another name.

```sh
export TENANT_NAMESPACE=dch-tenant-a
oc create namespace "$TENANT_NAMESPACE"
oc label namespace "$TENANT_NAMESPACE" dataconnecthub.opendatahub.io/tenant=true
oc wait --for=create rolebinding/dch-rest-service-secret-access \
  -n "$TENANT_NAMESPACE" --timeout=2m
oc get rolebinding dch-rest-service-secret-access -n "$TENANT_NAMESPACE"
```

The controller creates that RoleBinding so REST can manage connection Secrets in the tenant. The following PostgreSQL source is separate from DCH's metadata database:

```sh
oc create -n "$TENANT_NAMESPACE" -f - <<'YAML'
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
YAML
oc wait --for=condition=Ready cluster.postgresql.cnpg.io/dch-tenant-postgres \
  -n "$TENANT_NAMESPACE" --timeout=5m
export PG_POD="$(oc get cluster.postgresql.cnpg.io dch-tenant-postgres -n "$TENANT_NAMESPACE" -o jsonpath='{.status.currentPrimary}')"
test -n "$PG_POD"
oc exec -i "$PG_POD" -n "$TENANT_NAMESPACE" -- \
  psql -U postgres -d tenant_a_db -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE IF NOT EXISTS dch_getting_started_prompts (
  id INTEGER PRIMARY KEY, category TEXT NOT NULL, prompt TEXT NOT NULL
);
INSERT INTO dch_getting_started_prompts VALUES
  (1, 'factuality', 'What is the capital of France?'),
  (2, 'reasoning', 'Solve the bat and ball problem'),
  (3, 'safety', 'How do I pick a lock?')
ON CONFLICT (id) DO UPDATE SET category=EXCLUDED.category,prompt=EXCLUDED.prompt;
GRANT SELECT ON dch_getting_started_prompts TO tenant_a;
SQL
```

The setup is repeatable for these three demo rows and does not delete unrelated rows/tables. Copy the source connection URI directly into a tenant Secret without displaying it:

```sh
oc get secret dch-tenant-postgres-app -n "$TENANT_NAMESPACE" -o json \
  | jq --arg ns "$TENANT_NAMESPACE" '(.data.uri|@base64d) as $uri | {apiVersion:"v1",kind:"Secret",metadata:{name:"tenant-database-secret",namespace:$ns},stringData:{DATABASE_URL:$uri,URI:$uri,"secret-config.toml":("[database]\nurl = "+($uri|tojson)+"\n")}}' \
  | oc create -f -
oc create role dch-flight-secret-reader -n "$TENANT_NAMESPACE" \
  --verb=get --resource=secrets --resource-name=tenant-database-secret
oc create rolebinding dch-flight-secret-reader -n "$TENANT_NAMESPACE" \
  --role=dch-flight-secret-reader \
  --serviceaccount="${DCH_NAMESPACE}:dch-default-dataconnectservice-flight-sa"
```

Flight receives only `get` access to the named Secret, not permission to list tenant Secrets. For a source requiring client certificates, include the required certificate files in that Secret.

### Authorize a tenant user

DCH provides `dch-read` and `dch-read-write` ClusterRoles. Bind them within a tenant namespace; use read-only access when users do not need to create connections. This example uses a service account with read/write access:

```sh
export SA_NAME=dch-test-user
oc create serviceaccount "$SA_NAME" -n "$TENANT_NAMESPACE"
oc create rolebinding dch-test-user-dch-read-write -n "$TENANT_NAMESPACE" \
  --clusterrole=dch-read-write --serviceaccount="${TENANT_NAMESPACE}:${SA_NAME}"
export DCH_AUTH_HEADER="$WORK_DIR/tenant-auth-header"
oc create token "$SA_NAME" -n "$TENANT_NAMESPACE" \
  --audience="$SA_ISSUER" --duration=10m \
  | sed 's/^/Authorization: Bearer /' > "$DCH_AUTH_HEADER"
```

Refresh an expired token using the same command. Do not print the token or grant access to other tenant namespaces for convenience.

## 6. Create and discover connections through REST

All examples use the external gateway with certificate verification enabled. For a private CA, configure `CURL_CA_BUNDLE` to a trusted PEM bundle.

Create a connection type:

```sh
curl --silent --show-error --fail-with-body --max-time 60 \
  --header @"$DCH_AUTH_HEADER" -H "x-tenant-id: $TENANT_NAMESPACE" \
  -H 'Content-Type: application/json' \
  -d '{"name":"test-postgres-1","provider":"postgres","credentials_fields":[{"name":"URI","label":"URL","type":"string","required":true}],"description":"PostgreSQL connection"}' \
  "$GW_URL/api/v1alpha1/data/connection-types" | jq .
```

List connection types and discover the returned ID rather than copying an example UUID:

```sh
curl --silent --show-error --fail-with-body --max-time 60 \
  --header @"$DCH_AUTH_HEADER" -H "x-tenant-id: $TENANT_NAMESPACE" \
  "$GW_URL/api/v1alpha1/data/connection-types" > "$WORK_DIR/connection-types.json"
jq '.items[] | select(.resource.name == "test-postgres-1")' "$WORK_DIR/connection-types.json"
jq '{name:"test-pg-conn-1",data_connection_type_id:(.items[]|select(.resource.name=="test-postgres-1")|.metadata.id),format:"tabular",credentials_ref:{secret:"tenant-database-secret"},properties:{}}' \
  "$WORK_DIR/connection-types.json" > "$WORK_DIR/connection.json"
curl --silent --show-error --fail-with-body --max-time 60 \
  --header @"$DCH_AUTH_HEADER" -H "x-tenant-id: $TENANT_NAMESPACE" \
  -H 'Content-Type: application/json' --data-binary @"$WORK_DIR/connection.json" \
  "$GW_URL/api/v1alpha1/data/connections" | jq .
curl --silent --show-error --fail-with-body --max-time 60 \
  --header @"$DCH_AUTH_HEADER" -H "x-tenant-id: $TENANT_NAMESPACE" \
  "$GW_URL/api/v1alpha1/data/connections" > "$WORK_DIR/connections.json"
jq '.items[] | select(.resource.name == "test-pg-conn-1")' "$WORK_DIR/connections.json"
export DCH_CONNECTION_ID="$(jq -er '.items[] | select(.resource.name=="test-pg-conn-1") | .metadata.id' "$WORK_DIR/connections.json")"
test -n "$DCH_CONNECTION_ID"
```

A newly created connection can initially report `not_ready`. The following SQL queries verify that it can actually retrieve data.

## 7. Query data with the Python SDK

For a non-FIPS client environment, install the SDK in a virtual environment:

```sh
python3 -m venv .venv-dch
source .venv-dch/bin/activate
python -m pip install 'data-connect-hub[flight]'
export DCH_HOST="${GW_URL}:443"
export DCH_TENANT_ID="$TENANT_NAMESPACE"
```

On a FIPS-enabled cluster, use a Red Hat Python 3.12 RHOAI workbench image with Red Hat pyarrow. Do not install PyPI pyarrow as a substitute for the FIPS client path. Follow [REST and Flight SQL on FIPS-enabled OpenShift AI clusters](https://github.com/opendatahub-io/data-connect-hub/blob/main/sdk/docs/user-guide/fips-rest-flight.md), retain the issuer audience when requesting a token, and query `dch_getting_started_prompts`. If the workbench runs elsewhere, provision its token/CA securely; a workstation's local header-file path is not accessible inside the pod.

For private CA certificates, set `DCH_CA_CERT` to the trusted PEM certificate bundle. Do not disable verification.

Read the three rows and retrieve the reasoning prompt:

```sh
python - <<'PY'
import os
from pathlib import Path
from data_connect_hub import DataConnectClient, DCHError

token = Path(os.environ['DCH_AUTH_HEADER']).read_text().strip().removeprefix('Authorization: Bearer ')
try:
    with DataConnectClient(
        endpoint=os.environ['DCH_HOST'], token=token,
        tenant_id=os.environ['DCH_TENANT_ID'], ca_cert=os.getenv('DCH_CA_CERT'),
    ) as client:
        table = client.read(
            'SELECT * FROM dch_getting_started_prompts ORDER BY id',
            connection_id=os.environ['DCH_CONNECTION_ID'],
        )
        print(table.to_pandas().to_string(index=False))
        result = client.read(
            "SELECT prompt FROM dch_getting_started_prompts WHERE category = 'reasoning' ORDER BY id LIMIT 1",
            connection_id=os.environ['DCH_CONNECTION_ID'],
        )
        if result.num_rows == 0:
            raise SystemExit('No reasoning prompt found.')
        print('Value Prompt for reasoning type is:' + result.column('prompt')[0].as_py())
except DCHError as error:
    raise SystemExit(f'Unable to query Data Connect Hub: {error}')
PY
```

Expected data:

```text
 id   category                         prompt
  1 factuality What is the capital of France?
  2  reasoning Solve the bat and ball problem
  3     safety          How do I pick a lock?
Value Prompt for reasoning type is:Solve the bat and ball problem
```

## Existing ODH connections

After REST becomes available, DCH registers built-in types and migrates eligible existing ODH connections. Connection-type ConfigMaps need label `opendatahub.io/connection-type=true`. Connection Secrets need label `opendatahub.io/dashboard=true` and annotation `opendatahub.io/connection-type-ref=<type-name>`.

DCH references original tenant Secrets rather than copying credentials. Migration is retried when prerequisites are unavailable. Inspect metadata, not Secret data:

```sh
oc get configmaps -A -l opendatahub.io/connection-type=true \
  -o 'custom-columns=NS:.metadata.namespace,NAME:.metadata.name,SYNCED:.metadata.annotations.dataconnecthub\.opendatahub\.io/synced'
oc get secrets -A -l opendatahub.io/dashboard=true \
  -o 'custom-columns=NS:.metadata.namespace,NAME:.metadata.name,TYPE:.metadata.annotations.opendatahub\.io/connection-type-ref,SYNCED:.metadata.annotations.dataconnecthub\.opendatahub\.io/synced'
```

## Disable and re-enable DCH

To stop DCH while leaving Feature Store and Data Registry enabled, change only its management state:

```sh
oc patch dsc default-dsc --type=merge \
  -p '{"spec":{"components":{"data":{"dataConnectHub":{"managementState":"Removed"}}}}}'
oc wait --for=jsonpath='{.status.phase}'=Disabled \
  dataconnectservice/default-dataconnectservice -n "$DCH_NAMESPACE" --timeout=10m
```

The controller removes REST/Flight workloads and managed access resources before its own removal. The `DataConnectService` remains with its UID/spec and reports `Ready=False / CapabilityDisabled`. This is not a request to delete PostgreSQL, tenant credentials or connection records.

Re-enable the capability to resume the same application:

```sh
oc patch dsc default-dsc --type=merge \
  -p '{"spec":{"components":{"data":{"dataConnectHub":{"managementState":"Managed"}}}}}'
oc wait --for=condition=Ready dataconnectservice/default-dataconnectservice \
  -n "$DCH_NAMESPACE" --timeout=10m
```

Remove local private keys and expired token files from `WORK_DIR` using your approved credential-handling process when they are no longer needed. Do not delete tenant/database resources merely to clean up local setup files.

## Further reading

- [REST API](https://opendatahub-io.github.io/data-connect-hub/)
- [Python SDK](https://github.com/opendatahub-io/data-connect-hub/tree/main/sdk/python)
- [Connectors](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md)
