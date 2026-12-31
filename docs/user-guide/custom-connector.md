# DCH Bring Your Own Connector (BYOC)

DCH provides connectors such as Postgres, S3, Milvus and few others.
This guide shows how to build, deploy, test and implement your own connector. The guide is divided into two parts.The first part is to get familiar the whole process of build, deploy, test of a connector by using the provided sample connector. The second part gets into the details and provide guidance on how to build a more realistic connector in `Rust`.

## Table of Contents
- [DCH Bring Your Own Connector (BYOC)](#dch-bring-your-own-connector-byoc)
  - [Table of Contents](#table-of-contents)
  - [Prerequisites](#prerequisites)
  - [Set variables](#set-variables)
  - [Build, deploy, and test sample connector](#build-deploy-and-test-sample-connector)
    - [Create sample connector crate](#create-sample-connector-crate)
    - [Compile and run tests](#compile-and-run-tests)
    - [Build and push connector image](#build-and-push-connector-image)
    - [Deploy connector on cluster](#deploy-connector-on-cluster)
    - [Verify connector](#verify-connector)
    - [Get all supported connectors](#get-all-supported-connectors)
    - [Verify connection type](#verify-connection-type)
    - [Create connection using custom connection type](#create-connection-using-custom-connection-type)
    - [Get data from a custom connection](#get-data-from-a-custom-connection)
      - [Tabular Data](#tabular-data)
      - [Binary data](#binary-data)
    - [Connector Log](#connector-log)
    - [Controller Log](#controller-log)
    - [Summary](#summary)
  - [Building Custom Connector](#building-custom-connector)
    - [Common Connector Concerns](#common-connector-concerns)
    - [Choosing what your connector serves: tabular, binary, or both](#choosing-what-your-connector-serves-tabular-binary-or-both)
    - [`main.rs`](#mainrs)
      - [What `start_server` handles for you](#what-start_server-handles-for-you)
      - [Configuration: where it comes from and how it reaches your connector](#configuration-where-it-comes-from-and-how-it-reaches-your-connector)
    - [`connector.rs`](#connectorrs)
      - [`FlightConnector` trait](#flightconnector-trait)
      - [`DataReader` trait](#datareader-trait)
  - [Maintaining Custom Connector](#maintaining-custom-connector)
    - [Updating Names](#updating-names)
    - [Upgrading the Connector Image](#upgrading-the-connector-image)
    - [CI Workflows](#ci-workflows)
    - [Staying in sync with upstream DCH](#staying-in-sync-with-upstream-dch)
    - [Upgrading DCH](#upgrading-dch)

## Prerequisites

1. An OpenShift cluster with DCH installed. Refer to [Getting Started Guide](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/getting-started-ocp.md) for details. You will be building, testing custom connectors in this DCH instance.
   
2. Make sure your DCH installation supports custom connector:
    ```bash
    oc get crds dataconnectservices.dataconnecthub.opendatahub.io  -o yaml | fgrep "customConnectors:"
    ```
    You should see `customConnectors` as follows. If you don't see then the DCH installation needs to be updated to a newer version **before going any further**:

    ```console
    customConnectors:
    ```
3. An instance of `DataConnectService` CR since you will update this CR to add the sample connector. We will use the `default-dataconnectservice` instance:
    ```bash
    oc get DataConnectService default-dataconnectservice -n redhat-dch-infra
    ```
    You should see:
    ```console
    NAME                         PHASE   AGE
    default-dataconnectservice   Ready   3d22h
    ```
4. The development environment:
    - To have access to Rust stable 1.96+ (`rustup`, `cargo`). Connectors are written in Rust.
    - To have access to the DCH source (git@github.com:opendatahub-io/data-connect-hub.git) or a local clone where you can find the sample connector.
    - To have a container tooling (Docker or Podman) to build custom connector images. This guide uses Docker.
   - To have access to A container registry you can push connector images (e.g. `quay.io/your-org/...`).
  
## Set variables

Before running the commands below, review and set these variables for your cluster. 

```bash
# Existing DCH installation and DataConnectService.
export GW_HOST=`oc get route data-science-gateway -n openshift-ingress -o jsonpath='{.spec.host}'`
export GW_URL="https://${GW_HOST}"

export DCH_NAMESPACE=redhat-dch-infra
export DCS=default-dataconnectservice
export TENANT_NAMESPACE=dch-tenant-a

# Namespace where the Gateway HTTPRoutes live. This defaults to the applications namespace (for example redhat-ods-applications)
export ROUTE_NAMESPACE=redhat-ods-applications

# Follow  [Getting Started Guide](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/getting-started-ocp.md) to get user_token
export DCH_TOKEN=$user_token
export TENANT_DB_SECRET=tenant-database-secret # from getting-started-ocp.md

# Image registry - You need to provide an image registry.
export CONTAINER_REGISTRY=<quay.io/your-org>

# Sample connector.
export CONNECTOR_NAME=sample-connector
export CONNECTOR_TYPE_NAME=sample-type
export CONNECTOR_TYPE_PROVIDER=sample # Must be 'sample' as defined in connector.rs
export CONNECTOR_IMAGE=data-connect-hub-sample-connector:0.1.0
```

## Build, deploy, and test sample connector

### Create sample connector crate

- Clone DCH repo:
  ```bash
  DCH_GIT_REF=3.7  # Use the DCH release branch matching your cluster.
  git clone --branch "$DCH_GIT_REF" git@github.com:opendatahub-io/data-connect-hub.git
  cd data-connect-hub
  ```

- Copy the sample connector from the DCH repo:
  ```
  cp -r samples/custom-connector sample-connector
  cd sample-connector
  ```

- Run the following to point the DCH dependencies at the matching release branch. The sample connector's local `path` dependencies only resolve inside a DCH clone:
  ```bash
  DCH_GIT_REF="${DCH_GIT_REF:-3.7}"
  sed -i \
    -e 's|name = "custom-connector"|name = "sample-flight-service"|' \
    -e "s|{ path = \"../../libs/commons\" }|{ git = \"https://github.com/opendatahub-io/data-connect-hub.git\", branch = \"${DCH_GIT_REF}\" }|" \
    -e "s|{ path = \"../../services/flight\", default-features = false }|{ git = \"https://github.com/opendatahub-io/data-connect-hub.git\", branch = \"${DCH_GIT_REF}\", default-features = false }|" \
    -e "s|{ path = \"../../libs/fips-utils\" }|{ git = \"https://github.com/opendatahub-io/data-connect-hub.git\", branch = \"${DCH_GIT_REF}\" }|" \
    -e "s|{ path = \"../../libs/kube-utils\" }|{ git = \"https://github.com/opendatahub-io/data-connect-hub.git\", branch = \"${DCH_GIT_REF}\" }|" \
    -e "s|{ path = \"../../libs/pg-meta-store\" }|{ git = \"https://github.com/opendatahub-io/data-connect-hub.git\", branch = \"${DCH_GIT_REF}\" }|" \
    Cargo.toml
  ```

  **Notes:**
  - Updating `custom-connector` to `sample-flight-service` is deliberate so you can recall to update to a suitable name.
  - Use the DCH release branch matching your cluster (for example, `3.7`). If your release has a Git tag, prefer a tag and use `tag = "<tag>"` instead of `branch = "${DCH_GIT_REF}"` in each dependency. `git clone --branch` accepts either a branch or tag.
  - Run `cargo build` once to generate a lockfile for the pinned DCH source, commit `Cargo.lock`, and use `cargo build --locked` for subsequent builds.
  - `default-features = false` in flight service turns **off** all built-in
  connectors (postgres, sqlite, s3, milvus, elasticsearch, neo4j,
  uri, etc ...), so the binary contains only the sample connector.

### Compile and run tests

  - List the sample files:
    ```bash
    ls src
    ```
    You should see:
    ```
    connector.rs  main.rs
    ```
- As a first sanity check, run the example's tests — they should all pass:


  ```bash
  cargo fmt --check
  cargo test
  ```

  You should see output similar to:
  ```console
  ...
  running 9 tests
  test connector::tests::audit_query_honors_the_log_queries_flag ... ok
  test connector::tests::audit_query_truncates_long_queries ... ok
  test connector::tests::audit_records_do_not_change_reader_behavior ... ok
  test connector::tests::check_connection_succeeds ... ok
  test connector::tests::get_reader_serves_the_connection_when_uri_is_absent ... ok
  test connector::tests::get_reader_serves_the_connection_when_uri_is_present ... ok
  test connector::tests::list_tables_reports_the_static_table ... ok
  test connector::tests::read_tabular_streams_a_single_batch ... ok
  test connector::tests::schema_returns_the_static_table_schema ... ok

  test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
  ```

  **Note:** If you get error such as `failed to run custom build command for openssl-sys v0.9.118`, then you need to install `pkg-config` and OpenSSL development files. On Ubuntu/Debian, that would be:
  ```bash
  sudo apt update
  sudo apt install pkg-config libssl-dev
  ```

### Build and push connector image
- Copy `rust-toolchain.toml`, `Containerfile` and adapt for the sample as follows:

  ```bash
  cp ../services/flight/Containerfile ../rust-toolchain.toml .
  mkdir -p config/openssl
  cp ../config/openssl/fips.cnf config/openssl/
  sed -i \
    -e 's|^COPY libs/ ./libs/$|COPY src/ ./src/|' \
    -e '/^COPY connectors\//d' \
    -e '/^COPY services\//d' \
    -e 's|cargo build --release -p flight-service|cargo build --release --locked|' \
    -e 's|flight-service|sample-flight-service|g' \
    -e 's|Flight Service (gRPC/Arrow Flight)|custom connector Flight service|' \
    Containerfile
  ```
  **Notes:**
  - The copied `rust-toolchain.toml` pins the same Rust version DCH builds with, and
  the sample's `.dockerignore` keeps `target/` and local test secrets such as `config.yaml` out of the build context.
  - The runtime stage of `services/flight/Containerfile` installs the FIPS OpenSSL
  configuration, so `config/openssl/fips.cnf` must be part of the build context.
  - `sample-flight-service` matches the crate name chosen in a previous step. 

- Build and push:
  ```bash
  docker build -f Containerfile -t $CONTAINER_REGISTRY/$CONNECTOR_IMAGE .
  docker push $CONTAINER_REGISTRY/$CONNECTOR_IMAGE
  ```

### Deploy connector on cluster

- Get the DataConnectService CR:
  ```bash
  oc get dataconnectservice -n $DCH_NAMESPACE
  ```
  You should see:
  ```console
  NAME                         AGE
  default-dataconnectservice   9d
  ```
 - Add the sample connector to the DataConnectService CR:
   ```bash
   oc patch dataconnectservice $DCS -n $DCH_NAMESPACE --type=merge -p '
   {"spec":
     {"customConnectors":
       [
        {
          "name":"'"$CONNECTOR_NAME"'",
          "image":"'"$CONTAINER_REGISTRY/$CONNECTOR_IMAGE"'",
          "connectionType":
            {
              "name":"'"$CONNECTOR_TYPE_NAME"'",
              "provider":"'"$CONNECTOR_TYPE_PROVIDER"'",
              "label":"Sample",
              "description":"Sample custom connector",
              "credentialsFields":[
                {
                  "name": "URI",
                  "label": "Connection URI",
                  "required": true,
                  "type": "string",
                  "sensitive": false
                }
              ]
            },
          "serviceConfig":
          {
            "replicas":1
          }
        }
       ]
      }
    }'
   ```

- Get the DataConnectService CR again with `yaml` output:
  ```bash
  oc get dataconnectservice $DCS -n $DCH_NAMESPACE -o yaml
  ```
  You should see something similar to:
  ```console
  ...
  spec:
    customConnectors:
    - connectionType:
      credentialsFields:
        - label: Connection URI
          name: URI
          required: true
          sensitive: false
          type: string
        description: Sample custom connector
        label: Sample
        name: sample-type-name
        provider: sample-type-provider
      image: <container-registry>/data-connect-hub-sample-connector:0.1.0
      name: sample
      serviceConfig:
        replicas: 1
  ...
  status:
    conditions:
  - lastTransitionTime: "2026-11-20T17:25:32Z"
    message: All resources reconciled and ready
    observedGeneration: 6
    reason: Ready
    status: "True"
    type: Ready
  - lastTransitionTime: "2026-11-09T17:19:00Z"
    message: Manifests applied successfully
    observedGeneration: 6
    reason: ProvisioningComplete
    status: "True"
    type: ProvisioningSucceeded
  ```
  **Notes**:
  - Make sure the `status.message` is `All resources reconciled and ready`, `status.reason` is `Ready`, and `status.status` is `True`.

### Verify connector
Here are the step to verify the newly added sample connector.
The DCH operator creates a number of resources for the sample connector:
- Pods:
  ```bash
  oc get po -n $DCH_NAMESPACE -l app.kubernetes.io/name=$DCS-$CONNECTOR_NAME
  ```
  You should see running pod:
  ```console
  NAME                                                     READY   STATUS    RESTARTS   AGE
  dch-default-dataconnectservice-sample-connector-7cc7c8d68c44wwk   1/1     Running   0          14m
  ```
- Service:
  ```bash
  oc get svc -n $DCH_NAMESPACE -l app.kubernetes.io/name=$DCS-$CONNECTOR_NAME
  ```
  You should see:
  ```console
  NAME                                    TYPE        CLUSTER-IP       EXTERNAL-IP   PORT(S)             AGE
  dch-default-dataconnectservice-sample-connector     ClusterIP   172.30.247.130   <none>        8443/TCP,9090/TCP   17m
  ```

- `httproute` pointing to the service and the gateway:
    ```bash
    oc get httproute -n $ROUTE_NAMESPACE  $DCS-$CONNECTOR_NAME-route -o yaml
    ```

    You should see the routing setup for `Gateway` and sample connector Flight service:
    ```console
    spec:
      parentRefs:
      - group: gateway.networking.k8s.io
        kind: Gateway
        name: data-science-gateway
        namespace: openshift-ingress
      rules:
      - backendRefs:
        - group: ""
          kind: Service
          name: dch-default-dataconnectservice-sample-connector
          namespace: redhat-dch-infra
          port: 8443
          weight: 1
        matches:
        - headers:
          - name: x-custom-provider
            type: Exact
            value: sample
          path:
            type: PathPrefix
            value: /grpc.health.v1.Health
        - headers:
          - name: x-custom-provider
            type: Exact
            value: sample
          path:
            type: PathPrefix
            value: /arrow.flight.protocol.FlightService
    status:
      parents:
      - conditions:
        - lastTransitionTime: "2026-12-16T15:20:33Z"
          message: Route was valid
          observedGeneration: 1
          reason: Accepted
          status: "True"
          type: Accepted
        - lastTransitionTime: "2026-12-16T15:20:33Z"
          message: All references resolved
          observedGeneration: 1
          reason: ResolvedRefs
          status: "True"
          type: ResolvedRefs
        controllerName: openshift.io/gateway-controller/v1
        parentRef:
          group: gateway.networking.k8s.io
          kind: Gateway
          name: data-science-gateway
          namespace: openshift-ingress
      
    ```

    The route should report both `Accepted=True` and `ResolvedRefs=True` in
    `status.parents`. The `x-custom-provider` header selects this custom Flight service without
    intercepting the REST routes.

### Get all supported connectors

After the custom Flight service is ready and registered, clients can check if the custom connector
has been added to the list of supported connectors:

Install the Flight extra for the Python SDK if needed:

```bash
pip install "data-connect-hub[flight]"
```

```bash
python3 - <<'PY'
import os

from data_connect_hub import DataConnectClient

client = DataConnectClient(
    endpoint=os.environ["GW_HOST"],
    token=os.environ["DCH_TOKEN"],
    tenant_id=os.environ["TENANT_NAMESPACE"],
    insecure=os.getenv("DCH_INSECURE", "").lower() in ("1", "true", "yes"),
)

connectors = client.server_info()["supported_connectors"]
print("Discovered connectors:", connectors)
assert "sample" in connectors, "sample was not returned by GetSupportedConnectors"
PY
```
You should see `sample` in the list:
```bash
Discovered connectors: ['postgres', 'milvus', 'sqlite', 'elasticsearch', 'uri', 'neo4j', 's3', 'sample']
```

### Verify connection type

The controller creates the custom connection type automatically. Get and exam the sample connection type as follows:
- Get `sample` connection type ID:
  ```bash
  export SAMPLE_CONNECTION_TYPE_ID=$(curl -sk \
    -H "Authorization: Bearer $DCH_TOKEN" \
    -H "x-tenant-id: $TENANT_NAMESPACE" \
    "$GW_URL/api/v1alpha1/data/connection-types" | \
    jq -r '.items[] | select(.resource.name == "'"$CONNECTOR_TYPE_NAME"'" and .resource.provider == "'"$CONNECTOR_TYPE_PROVIDER"'") | .metadata.id' | head -n 1)
  test -n "$SAMPLE_CONNECTION_TYPE_ID"
  echo "$SAMPLE_CONNECTION_TYPE_ID"
  ```
  You should see similar to:
  ```console
  a9ce4fa1-7d54-4775-a3d1-0c9230248359
  ```
- Get `sample` connection type using ID:
  ```sh
  curl -k -H "Authorization: Bearer $DCH_TOKEN" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connection-types/${SAMPLE_CONNECTION_TYPE_ID}" | jq .
  ```
  You should see similar to:
  ```console
  {
    "metadata": {
      "id": "a9ce4fa1-7d54-4775-a3d1-0c9230248359",
      "tenant_id": "redhat-dch-infra",
      "created_at": "2026-12-16T15:20:34Z",
      "updated_at": "2026-12-16T15:20:52Z"
    },
    "resource": {
      "name": "sample-type",
      "label": "Sample",
      "provider": "sample",
      "description": "Sample custom connector",
      "credentials_fields": [
        {
          "name": "URI",
          "label": "Connection URI",
          "required": true,
          "type": "string",
          "sensitive": false,
          "multiple": false
        }
      ]
    },
    "status": {
      "supported_formats": [
        "tabular",
        "binary"
      ],
      "flight_ready": true,
      "flight_url": "https://dch-default-dataconnectservice-sample-connector.redhat-dch-infra.svc:8443",
      "updated_at": "2026-12-16T15:20:52Z"
    }
  }
  ```
  **Notes:**
  - `flight_url` is the internal Flight service endpoint for the sample connector matching with the service listed above.
  - `flight_ready` being `true`means DCH knows a Flight service exists at `flight_url`.
  - The connector type `provider` is `sample`.
  - The connector type supports the `tabular` and `binary` formats. 
  - If the connection type is not present, inspect the `InitDataConnectionType` resource:
    ```bash
    oc get initdataconnectiontype -n "$DCH_NAMESPACE" \
      "$DCS-$CONNECTOR_NAME" -o yaml
    ```

### Create connection using custom connection type
- We will reuse the `$TENANT_DB_SECRET` setup in [Getting Started Guide](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/getting-started-ocp.md). As with the default flight service, we also need to grant the sample connector access connection secrets in a tenant namespace by creating role binding for its service account:
  ```bash
  oc apply -f - <<EOF
  apiVersion: rbac.authorization.k8s.io/v1
  kind: RoleBinding
  metadata:
    name: dch-sample-secret-reader
    namespace: $TENANT_NAMESPACE
  roleRef:
    apiGroup: rbac.authorization.k8s.io
    kind: Role
    name: dch-flight-secret-reader
  subjects:
    - kind: ServiceAccount
      name: dch-$DCS-$CONNECTOR_NAME-sa
      namespace: $DCH_NAMESPACE
  EOF
  ```
  Here is the role `dch-flight-secret-reader` again:
  ```bash
  oc get role dch-flight-secret-reader -n $TENANT_NAMESPACE -o yaml
  ```
  You should see:
  ```console
  ...
  rules:
  - apiGroups:
    - ""
    resourceNames:
    - tenant-database-secret
    resources:
    - secrets
    verbs:
    - get
  ```

- Create a connection using `sample` connection type and the secret:
  ```bash
  curl -sk -X POST -H "Content-Type: application/json" -H "Authorization: Bearer $DCH_TOKEN" -H "x-tenant-id: $TENANT_NAMESPACE" -d '{
    "name": "sample-connection",
    "data_connection_type_id": "'$SAMPLE_CONNECTION_TYPE_ID'",
    "format": "tabular",
    "credentials_ref": {"secret": "'$TENANT_DB_SECRET'"},
    "properties": {}
    }'  "$GW_URL/api/v1alpha1/data/connections" | jq .
  ```
  You should see similar to:
  ```console
  {
    "metadata": {
      "id": "8579f9e3-e6d4-44e3-989e-b385c9f4c4ef",
      "tenant_id": "dch-tenant-a",
      "created_at": "2026-12-16T15:32:47Z",
      "updated_at": "2026-12-16T15:32:47Z"
    },
    "resource": {
      "name": "sample-connection",
      "data_connection_type_id": "a9ce4fa1-7d54-4775-a3d1-0c9230248359",
      "format": "tabular",
      "credentials_ref": {
        "secret": "tenant-database-secret"
      },
      "properties": {}
    },
    "status": {
      "state": "not_ready",
      "updated_at": "2026-12-16T15:32:47Z"
    }
  }
  ```
- Find the created connection by name `sample-connection` and export the connection ID:  
  ```bash
  export SAMPLE_CONNECTION_ID=$(curl -sk -H "Authorization: Bearer $DCH_TOKEN" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq -r --arg n "sample-connection" '.items[] | select(.resource.name==$n) | .metadata.id')

  echo SAMPLE_CONNECTION_ID=$SAMPLE_CONNECTION_ID
  ```

- Invoke the connection checking process:
  ```bash
  curl -sk -X POST \
  -H "Authorization: Bearer $DCH_TOKEN" \
  -H "x-tenant-id: $TENANT_NAMESPACE" \
  "${GW_URL}/api/v1alpha1/data/connections/${SAMPLE_CONNECTION_ID}/readiness" | jq .
  ```
- Get the connection again. The `status` now should be `ready` meaning the datasource can be connected successfully:
  ```bash
  curl -k -H "Authorization: Bearer $DCH_TOKEN" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections/${SAMPLE_CONNECTION_ID}" | jq .
  ``` 
  You should see similar to:
  ```console
  {
    "metadata": {
      "id": "8579f9e3-e6d4-44e3-989e-b385c9f4c4ef",
      "tenant_id": "dch-tenant-a",
      "created_at": "2026-12-16T15:32:47Z",
      "updated_at": "2026-12-16T15:36:31Z"
    },
    "resource": {
      "name": "sample-connection",
      "data_connection_type_id": "a9ce4fa1-7d54-4775-a3d1-0c9230248359",
      "format": "tabular",
      "credentials_ref": {
        "secret": "tenant-database-secret"
      },
      "properties": {}
    },
    "status": {
      "state": "ready",
      "message": "Connection check successful",
      "updated_at": "2026-12-16T15:36:31Z"
    }
  }
  ```
### Get data from a custom connection
#### Tabular Data
As shown in [Getting Started Guide](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/getting-started-ocp.md), we will use the Python SDK to fetch data. There's only one difference for a custom connector comparing to default connectors: for a custom connector, you will need to set an optional `custom_provider` parameter to the connector provider name as specified in the `dataconnectservice` CR.
With this additional parameter, the Python SDK sends the `x-custom-provider`
header on Flight requests so the Gateway can route them to the correct custom Flight service. Example:

```python
client = DataConnectClient(
    endpoint="<gateway-host>",
    token="<bearer-token>",  # nosemgrep: generic-hardcoded-secret
    tenant_id="dch-tenant-a",
    custom_provider="sample",
)
```

The following code is similar to that in [Getting Started Guide](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/getting-started-ocp.md). Note the `custom_provider` argument to `DataConnectClient`:
  ```sh
  export DCH_HOST="${GW_URL}:443"
  export DCH_TENANT_ID="${TENANT_NAMESPACE}"
  export CONN_NAME="sample-connection"
  export DCH_CONNECTION_ID=$(curl -sk -H "Authorization: Bearer $DCH_TOKEN" -H "x-tenant-id: $TENANT_NAMESPACE" "${GW_URL}/api/v1alpha1/data/connections" | jq -r --arg n "$CONN_NAME" '.items[] | select(.resource.name==$n) | .metadata.id')

  python - <<'PY'
  import os
  import sys
  import warnings

  from data_connect_hub import DataConnectClient, DCHError

  warnings.filterwarnings(
    "ignore",
    message=r"^Cannot disable autocommit; conn will not be DB-API 2\.0 compliant$",
    category=Warning,
    module=r"adbc_driver_manager\.dbapi",
  )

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
        custom_provider="sample",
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

  You should see the hard-coded data from the sample connector:
  ```
 id                                       message
  1               hello from the sample connector
  2     served for connection 'sample-connection'
  3 replace these rows with data from your source
  ```

  If you see the above output then you have successfully built, deployed, tested the sample connector. In particular, the gRPC call to get data has been properly routed to the sample connector Flight service by specifying the provider name in the `custom_provider` parameter.

  To build a real connector, refer to [Building Custom Connector](#building-custom-connector) for guidance. During connector development, you will refer back to this section to build, deploy, test.

#### Binary data
Downloading the sample's binary object (`sample-data.bin`) through REST — the
    `GET /api/v1alpha1/data/connections/{id}/binary` route or the SDK's
    `download_binary()` — is not supported for custom connectors and fails closed
    with `401`. This is a deliberate security restriction, not a bug: the REST
    service never presents its pod service-account token to a custom connector,
    because a registrant-controlled pod must not be able to capture that token, and the download `GetFlightInfo` requires an authenticated token.

  Connectors that serve the `binary` format expose raw objects — the sample connector serves one object, `sample-data.bin`, through `read_binary`. Because the REST binary route fails closed for custom connectors (see the note above), binary data is fetched with a direct Flight client carrying a user token — the same `x-custom-provider` header routing used by `client.read()` above. The SDK does not wrap this path yet, so the example below uses `pyarrow.flight` directly. It reuses the environment variables set in the previous section:

  ```sh
  python - <<'PY'
  import os
  import sys

  import pyarrow.flight as flight

  required = ("DCH_HOST", "DCH_TOKEN", "DCH_TENANT_ID", "DCH_CONNECTION_ID")
  missing = [name for name in required if not os.getenv(name)]
  if missing:
      sys.exit(f"Please set these environment variables: {', '.join(missing)}")

  # Must match the Flight service contract (services/flight/src/flight/service.rs).
  DOWNLOAD_TYPE_URL = "dataconnethub.opendatahub.io/download"
  SAMPLE_BINARY_PATH = "sample-data.bin"


  def encode_varint(value: int) -> bytes:
      out = bytearray()
      while True:
          byte = value & 0x7F
          value >>= 7
          out.append(byte | (0x80 if value else 0x00))
          if not value:
              return bytes(out)


  def encode_len_field(field_number: int, data: bytes) -> bytes:
      tag = bytes([(field_number << 3) | 2])  # wire type 2: length-delimited
      return tag + encode_varint(len(data)) + data


  def encode_any(type_url: str, value: bytes) -> bytes:
      # Protobuf Any: field 1 = type_url, field 2 = value.
      return encode_len_field(1, type_url.encode()) + encode_len_field(2, value)


  connect_kwargs = {}
  if os.getenv("DCH_INSECURE", "").lower() in ("1", "true", "yes"):
      connect_kwargs["disable_server_verification"] = True
  ca_cert = os.getenv("DCH_CA_CERT")
  if ca_cert:
      with open(ca_cert, encoding="utf-8") as f:
          connect_kwargs["tls_root_certs"] = f.read().encode()

  # Same routing and auth as the tabular example above: x-custom-provider sends
  # the call to the sample connector Flight service; x-data-connection-id
  # selects the connection the object is served from.
  headers = [
      (b"authorization", f"Bearer {os.environ['DCH_TOKEN']}".encode()),
      (b"x-tenant-id", os.environ["DCH_TENANT_ID"].encode()),
      (b"x-custom-provider", b"sample"),
      (b"x-data-connection-id", os.environ["DCH_CONNECTION_ID"].encode()),
  ]
  call_options = flight.FlightCallOptions(headers=headers)

  # The SDK connects to grpc+tls://<host>[:<port>]; DCH_HOST may carry a scheme.
  host = os.environ["DCH_HOST"].split("://", 1)[-1].rstrip("/")
  client = flight.connect(f"grpc+tls://{host}", **connect_kwargs)

  # 1) GetFlightInfo carries the object path in the command and returns a ticket.
  command = encode_any(DOWNLOAD_TYPE_URL, SAMPLE_BINARY_PATH.encode())
  info = client.get_flight_info(flight.FlightDescriptor.for_command(command), call_options)
  ticket = info.endpoints[0].ticket

  # 2) DoGet streams RecordBatches with a single "data" Binary column, one
  #    chunk per batch. Concatenate the chunks to rebuild the object.
  table = client.do_get(ticket, call_options).read_all()
  data = b"".join(table.column("data").to_pylist())
  print(data.decode(), end="")
  PY
  ```

  You should see the payload served by the sample connector:
  ```
  hello from the sample connector binary download
  ```

### Connector Log
  Examine sample connector log:
  ```bash
  oc logs -n $DCH_NAMESPACE -l app.kubernetes.io/name=$DCS-$CONNECTOR_NAME
  ```
  You should see similar to:
  ```console

 {"cipher_suites":"[TLS13_AES_256_GCM_SHA384, TLS13_AES_128_GCM_SHA256, TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384, TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384]","cipher_suites_fips":true,"config_fips":true,"context_fips":true,"default_context_fips":true,"key_provider_fips":true,"kx_groups":"[secp256r1, secp384r1, secp521r1]","kx_groups_fips":true,"level":"INFO","logger":"fips_utils","msg":"installed OpenSSL-backed rustls crypto provider","provider_fips":true,"secure_random_fips":true,"service.name":"data-connect-hub","signature_schemes":"[RSA_PSS_SHA256, RSA_PSS_SHA384, RSA_PSS_SHA512, RSA_PKCS1_SHA256, RSA_PKCS1_SHA384, RSA_PKCS1_SHA512, ECDSA_NISTP256_SHA256, ECDSA_NISTP384_SHA384, ECDSA_NISTP521_SHA512]","signature_verification_fips":true,"ts":"2026-12-21T16:31:54.424521Z"}
{"level":"INFO","logger":"sample_flight_service","msg":"Starting custom connector Flight service","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.424569Z"}
{"audit_enabled":true,"audit_log_queries":false,"level":"INFO","logger":"sample_flight_service","msg":"Audit logging is enabled, query logging is disabled","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.424580Z"}
{"level":"INFO","logger":"commons::utils","msg":"No trace exporter configured; spans are not exported","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.424585Z"}
{"level":"INFO","logger":"flight_service","msg":"TLS enabled with enforced minimum VersionTLS12 (cert: /etc/tls/private/tls.crt, key: /etc/tls/private/tls.key)","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.426070Z"}
{"level":"INFO","logger":"flight_service","msg":"Prometheus metrics enabled on 0.0.0.0:9090","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.426086Z"}
{"level":"INFO","logger":"actix_server::builder","msg":"starting 1 workers","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.427143Z"}
{"level":"INFO","logger":"flight_service::flight::metrics","msg":"Prometheus metrics endpoint listening on http://0.0.0.0:9090/metrics","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.427163Z"}
{"level":"INFO","logger":"actix_server::server","msg":"Actix runtime found; starting in Actix runtime","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.427171Z"}
{"level":"INFO","logger":"actix_server::server","msg":"starting service: \"actix-web-service-0.0.0.0:9090\", workers: 1, listening on: 0.0.0.0:9090","service.name":"data-connect-hub","ts":"2026-12-21T16:31:54.427181Z"}
{"ts":"2026-12-21T16:32:14.849583Z","logger":"audit","service.name":"data-connect-hub","request_id":"895a5bbd-f050-4d64-83b7-84f9fd738592","audit.actor":"anonymous","caller_principal":"anonymous","request_path":"/arrow.flight.protocol.FlightService/DoAction","audit.tenant_id":"","audit.resource":"connector_catalog","audit.action":"list","grpc_status":"OK","duration_ms":0}
{"ts":"2026-12-21T16:32:15.644605Z","logger":"audit","service.name":"data-connect-hub","request_id":"c4e0b1f0-bca8-4dbb-8924-e9920bb5fd8f","audit.actor":"anonymous","caller_principal":"anonymous","request_path":"/arrow.flight.protocol.FlightService/DoAction","audit.tenant_id":"redhat-dch-infra","audit.resource":"connector_catalog","audit.action":"list","grpc_status":"OK","duration_ms":0}
  ```

### Controller Log
You can also see logging entries related to custom connectors in the controller log:
```bash
oc logs  -l app.kubernetes.io/name=dc-controller -n redhat-ods-applications --tail=1000 | fgrep Custom
```
You should see similar to:
```console
{"level":"info","ts":"2026-12-21T15:49:40Z","logger":"dc-controller","msg":"Custom connector: reconciled","service.name":"data-connect-hub","controller":"dataconnectservice","controllerGroup":"dataconnecthub.opendatahub.io","controllerKind":"DataConnectService","DataConnectService":{"name":"default-dataconnectservice","namespace":"redhat-dch-infra"},"namespace":"redhat-dch-infra","name":"default-dataconnectservice","reconcileID":"361f8e9a-97c6-4acd-a362-27b86a8ed5bf","entry":"sample-connector","namespace":"redhat-dch-infra"}
{"level":"info","ts":"2026-12-21T15:49:40Z","logger":"dc-controller","msg":"Custom connector: InitDataConnectionType already exists","service.name":"data-connect-hub","controller":"dataconnectservice","controllerGroup":"dataconnecthub.opendatahub.io","controllerKind":"DataConnectService","DataConnectService":{"name":"default-dataconnectservice","namespace":"redhat-dch-infra"},"namespace":"redhat-dch-infra","name":"default-dataconnectservice","reconcileID":"361f8e9a-97c6-4acd-a362-27b86a8ed5bf","entry":"sample-connector"}
{"level":"info","ts":"2026-12-21T15:49:41Z","logger":"dc-controller","msg":"Custom connector: flight service already registered","service.name":"data-connect-hub","controller":"dataconnectservice","controllerGroup":"dataconnecthub.opendatahub.io","controllerKind":"DataConnectService","DataConnectService":{"name":"default-dataconnectservice","namespace":"redhat-dch-infra"},"namespace":"redhat-dch-infra","name":"default-dataconnectservice","reconcileID":"361f8e9a-97c6-4acd-a362-27b86a8ed5bf","entry":"sample-connector","instance":"default-dataconnectservice-sample-connector","provider":"sample"}
```

### Summary
  - The provider name (e.g. `sample`) is important and hardcoded in the sample `connector.rs`. If you decide to change the provider name then you will also need to change it in `connector.rs`.
  - Once a custom connection type is created, it won't be automatically updated or deleted by the DCH controller.


## Building Custom Connector

### Common Connector Concerns
First, review [Connectors](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md) for common connector concerns such as download limits, query timeouts, URL limits, etc ... and considering supporting similarly for your connectors.

### Choosing what your connector serves: tabular, binary, or both
Both formats travel the same way — a stream of Arrow `RecordBatch`es. The difference is what the batches contain and which protocol reaches them:
- **Tabular**: batches carry many typed columns, many rows per batch. Choose this when the source answers typed queries — SQL (postgres, sqlite), a request spec (milvus, elasticsearch), Cypher (neo4j).
- **Binary**: batches carry a single non-nullable `data` column of Arrow `Binary` — the raw bytes of a file/object, re-cut into `chunk_size`-sized pieces, one piece per batch. Choose this when the source serves files or objects (s3, uri). A source can serve both — s3 and uri parse file formats through the tabular path and serve raw objects through the binary path, and the sample connector demonstrates the same dual shape (`read_tabular` for rows, `read_binary` for `sample-data.bin`).

**Binary reachability today:** the REST `GET /connections/{id}/binary` route (and the SDK's `download_binary()`) reaches only the platform Flight service's built-in connectors. REST never presents its pod service-account token to a custom connector — a registrant-controlled pod must not capture it (CWE-522) — and the download `GetFlightInfo` requires a token, so a proxied download against a custom connector fails closed with `401`. Direct Flight clients carrying a user token can download from a custom connector.

A connector has two main source files `main.rs` and `connector.rs`:

### `main.rs`
`main.rs` responsibilities (with relevant code annotations) are as follows. As a connector developer, this is just for your information:
1. Register the connector (`build_connectors_registry`).
2. Install the FIPS crypto provider (`fips_utils::install_crypto_provider()`).
3. Parse args, load config/secret config, validate query options (`CommandLineArgs::parse()`, `load_config`, `config.query.validate`, respectively).
4. Read trace/audit config from env, init tracing with service name (`TraceConfig::from_env()`, `AuditConfig::from_env()`).
5. Setup server (`tonic::transport::Server::builder()`), TLS (`configure_tls` returns the acceptor `start_server` serves with; in-cluster certificates are mounted at `/etc/tls/private`, and a local run without them serves plaintext), and the metrics endpoint (`configure_metrics`, Prometheus on port 9090).
6. Acquire the identity it will use for all credential lookups (`KubeSecretStore::try_default()`), and connect to the DCH PostgreSQL metadata store that holds connections/connection types (`PgMetaStore::new`).
7. Build the Arrow Flight/Flight SQL service and run it (`start_server`).

#### What `start_server` handles for you
Don't replace the `start_server()` call with your own gRPC server setup. `start_server` owns:
- The **auth** middleware: TokenReview authentication, SubjectAccessReview authorization, and the unauthenticated-readiness allowance described below.
- The **audit** middleware, so every RPC is audited the same way the platform Flight service audits its calls.
- Per-RPC tracing, the gRPC health service, TLS serving, and stream idle timeouts.

#### Configuration: where it comes from and how it reaches your connector
The binary reads two files: `--config` (the `config.toml` rendered from a ConfigMap) and `--secret-config` (optional; a `secret-config.toml` from a Secret — this is where the metadata-store database URL lives, and dc-controller requires that secret). Keys that matter to you:
- `[connectors.<provider>]` — your connector's own settings; see below for how they get there.
- `query.batch_size` — the batch size your `read_tabular` receives through `QueryOptions`.
- `[auth]` — controller-managed. It writes `allow_unauthenticated_readiness = true` (and never `trusted_rest_principal`) for custom connectors, so do not hand-edit it.

Your connector's settings travel CR → ConfigMap → your binary: set `spec.customConnectors[].serviceConfig.connectors` entries on the DataConnectService, dc-controller renders them into the `[connectors.<provider>]` section of your ConfigMap, and `load_config` exposes them through `config.connectors`. Pass that into your connector's constructor — `S3Connector` reading its `ConnectorConfig` for `chunk_size` and timeouts is the pattern to copy. This is the only supported way to configure your connector in-cluster.

As a connector developer, there are only few instances when you need to touch `main.rs`, for example:
1. Registering your connector - by swapping out `SampleConnector`.
2. Renaming so traces/logs identify your service - by updating `init_tracing_json("custom-connector", ...)`.
3. Feeding your connector's configuration into its constructor, as described in [Configuration](#configuration-where-it-comes-from-and-how-it-reaches-your-connector).
4. Porting upstream sample updates — when `samples/custom-connector/src/main.rs` changes, mirror it.

### `connector.rs`
`connector.rs` implements DCH's `FlightConnector` and `DataReader` traits, allowing the data source to plug into DCH's Flight SQL service. These interfaces are described below:

#### `FlightConnector` trait
The responsibilities for `FlightConnector` trait are:
1. Providing identity in simple self-explained functions `provider()`, `description()`, `supported_formats()`.
2. Returning a reader for actual data access in `get_reader()`.
   - Inputs:
     - `data_connection`: This contains connection information such as connection id, tenant_id, data connection type id, format, credentials_ref.
     - `credentials_resolver`: As shown in the sample connector, this is used to fetch credentials such as `URI/CA_CERT` for Postgres, `KEY_URI` for Sqlite - from the secret behind `credentials_ref`. These credentials then can be used for connections for example with `sqlx::postgres::PgConnectionOptions` for Postgres, with `sqlx::SqlitePool` for Sqlite.
   - Outputs:
     - A struct implements `DataReader` (described below). The struct should contain a connection client such as `PgPool` for Postgres, `SqlitePool` for Sqlite - built from the inputs.

#### `DataReader` trait
`DataReader` is the per-connection data-access part. It holds the established client/pool and does the actual query work. Its methods are:
1. `provider()`: returns the connection type provider name (used in tracing/logging).
     - Input: `self`
     - Output: `String` - the connection type provider name, e.g. `example`.
2. `schema()`: given a query string, this function describes the query without executing the query. It prepares/plans the query against the source and return the query text plus its Arrow `Schema` (columns and types). This function is called by Flight SQL command `CommandStatementQuery`.
    - Input:
      - `self`
      - `query: &str`: This can be different for different connectors. For example, SQL for Postres and Sqlite, S3 object key for S3, request spec (URL + options) for uri, JSON request spec for Milvus and Elasticsearch, Cypher for neo4j. 
    - Output:
      - `Arc<Query>`: `Query` contains the input `query`, and `arrow::datatypes::Schema` which is basically an ordered list of data field with name and data type. How to obtain the fields can also be different for different connectors:
        - Postgres, sqlite: from a prepared statement of the query.
        - s3: Depending if the file format is Json, Csv, JsonLines, Parquet, fetch footer only, sample data, or entire object, and returns one set of fields out of any of the four formats.
        - uri: fetches the entire response. Depending if the file format is Json, Csv, JsonLines, Parquet, returns one set of fields out of any of the four formats.
3. `read_tabular()`: runs the query and streams its results as `RecordBatch`es. This function is called by Flight SQL `DoGet` after `get_flight_info`.
    - Input:
      - `self`
      - `query: Arc<Query>`: the query text and its schema, as returned by `schema`.
      - `options: &QueryOptions`: carries `batch_size`, the maximum number of rows per batch.
    - Output: `QueryOutput` — a boxed stream of `RecordBatch`es, each matching `query.schema` with at most `options.batch_size` rows.
    - Yield batches as they fill instead of collecting the result first: postgres and sqlite wrap a streaming cursor in `async_stream::try_stream!` and emit one batch every `batch_size` rows. Buffering the whole response before slicing it into batches (milvus Search/Get, s3's whole-file JSON) is a last resort for sources without cursors — a large result must never sit fully in memory.
4. `can_read_binary()`: given a path, returns whether a binary read of the path is allowed. Implement this function only if the data source supports reading binary. 
    - Input: `self`, `query: Arc<BinaryQuery>`. 
    - Output: `Ok(())` if can read binary at `query.path`, else `ConnectionError`. 
    - The function simply checks whether a binary read of `query.path` is allowed (e.g., S3/URI validate the path/size before the actual download). Example:
       - Uri: `reqwest::Client.request(reqwest::Method::HEAD, &query.path)` 
5. `read_binary()`: given a path, returns a stream of data pointed to by the path. Implement this function only if the data source supports reading binary. 
   - Input: `self`, `query: Arc<BinaryQuery>`
   - Output: `QueryOutput` (defined in `libs/commons/src/api/connector.rs`) which is a boxed stream of batches of `arrow::record_batch::RecordBatch`.
   - Stream raw bytes of a file/object as single-column Binary RecordBatches (used by the REST GET .../binary download route)
   - Every batch has exactly one column — `Field::new("data", DataType::Binary, false)`. Re-cut whatever the transport hands you into `config.chunk_size` pieces so a single batch stays bounded, and enforce `config.binary_response_limit()` inside the stream as bytes accumulate (s3 does both; see `S3Reader::read_binary`).
   - Fail fast in `can_read_binary`: it runs during `GetFlightInfo`, so an oversized or missing object surfaces as a quick REST 413/404 before any bytes are transferred, and the audit trail records the failed setup.
   - Review [Connectors](https://github.com/opendatahub-io/data-connect-hub/blob/main/docs/user-guide/connectors.md) for common connector concerns such as download limits, query timeouts.
   - Reachability today: the REST proxy route reaches only the platform Flight service's built-in connectors — REST never presents its pod token to a custom connector (CWE-522), and the download `GetFlightInfo` requires a token, so a proxied download against a custom connector fails closed with 401. Direct Flight clients carrying a user token can still download.
6. `check_connection()`: Checks liveness/readiness probe for a data source. This function used by connection readiness audits.
   - Input: `self`.
   - Output: `Ok(())` if successful, else `ConnectionError`.
   - Check by making calls to check data source. Examples:
      - Sqlite: `sqlx::query("SELECT 1")`
      - Uri: `reqwest::Client.request(reqwest::Method::HEAD, "")`

7. `list_tables()`: Optional. This function is called by the Arrow Flight SQL `CommandGetTables` RPC. Recommended for any source with enumerable tables or objects — it powers the table browser in SQL clients and BI tools; s3 treats object keys ending in a known format as tables, and milvus lists collections.
   - Input:
     - `self`.
     - `table_name_filter: Option<&str>` is an optional SQL LIKE-style pattern (% = any run of chars, _ = one char) that narrows which tables are returned.
     - `include_schema: bool` makes each `TableInfo` in the output carry a `table_schema` with the table's column layout (in Postgres, `list_tables` obtains it by preparing `SELECT * FROM <table> LIMIT 0` and reusing the same pg_type_to_arrow mapping that `schema()` uses). 
    - Output: `Vector<TableInfo>` containing catalog/schema/table name/type; if not implemented, an empty vec is returned. 

## Maintaining Custom Connector

### Updating Names
During development, if you need to update any of the **name** fields as shown:
```console
  spec:
    customConnectors:
    - connectionType:
      credentialsFields:
        - label: Connection URI
          name: URI
          required: true
          sensitive: false
          type: string
        description: Sample custom connector
        label: Sample
        name: sample-type-name  <===
        provider: sample-type-provider  <===
      image: <container-registry>/data-connect-hub-sample-connector:0.1.0
      name: sample  <===
      serviceConfig:
        replicas: 1
```
then it's easiest if you follow this sequence:
1. Remove the entry from the CR.
1. Delete each **connection** referencing the old type first (DELETE /api/v1alpha1/data/connections/{id}) — the meta store refuses type deletion while connections reference it.
1. Delete the connection type by UUID (GET /connection-types → DELETE /connection-types/{id}) — by ID only, no delete-by-name.
1. Re-add the entry to the CR with new names.

### Upgrading the Connector Image
DCH stores the connector list your image advertises when the flight service is first registered. It does not refresh that list while the entry exists: a later registration is treated as already registered. If an upgraded image changes its advertised connectors, the stored registration keeps the old list. Connection types for newly advertised connectors can remain `not ready`, and types for removed connectors can remain ready.

To refresh the stored list, use the same remove-and-re-add approach:
1. Remove the entry from the CR.
1. Wait for the controller to finish removing it before re-adding it. For example, verify that the entry's Deployment is gone or check the controller log for `Custom connector: unregistered flight service`. If you remove and re-add the entry before the controller processes the removal, the existing registration may remain.
1. If the provider or connection type name also changed, delete each **connection** referencing the old type, then delete the connection type by UUID as described in [Updating Names](#updating-names).
1. Re-add the entry. The new registration probes the upgraded image and stores its advertised connector list.

If only the image changed and the names stayed the same, deleting connections and the connection type is unnecessary; remove, wait for removal, and re-add the entry.

### CI Workflows
There are several useful CI workflows on DCH repo that you should consider to copy and adapt if you were to have your custom connectors in a repo. The number of CI workflows on DCH repo increases overtime so make sure to review:
- Build/lint/unit test (from `build-and-test.yml`).
- FIPS image tests (from `fips-image-test.yml`).
- Supply chain (from `supply-chain.yaml`) — runs cargo audit (known security advisories) and cargo deny (banned crates, incompatible licenses, suspicious download sources) against your Cargo.lock.
- Secret scanning (from `ci-secret-scanning.yml`) — scans your entire git history for patterns that look like real credentials, so a secret you committed and deleted later still gets caught.
- Typos (from `ci-check-typos.yml`) — spell check over all text files that catches errors in code, comments, and docs.
- Semgrep (from `ci-semgrep.yml`) — static analysis looking for dangerous code idioms — for a Rust connector mostly hardcoded-secret detection.

### Staying in sync with upstream DCH
You should regularly check for changes in upstream DCH, update your custom connectors, and rebuild regularly even without code changes — the UBI9 base image and OpenSSL get CVE patches. Here are the files to keep in sync:
- `rust-toolchain.toml`: copy again when upstream changes.
- `config/openssl/fips.cnf`: copy again when upstream changes.
- `src/main.rs`, `src/connector.rs`: port upstream sample fixes only if you have not diverged.
- `Cargo.toml`: re-copy from upstream sample, then re-run the above `sed` block —
           never hand-edit; the sed is the source of truth for the delta.
- `Containerfile`: re-copy from upstream, then re-run the above `sed` block;
           always diff the freshly derived version against yours — if
           upstream added lines the sed does not transform (e.g. a new
           COPY config/... line), the sed list itself needs extending.
- `Cargo.lock`: after changing the DCH release ref or dependencies, regenerate it with `cargo build`, review the resolved revisions, and commit the updated lockfile.

You should version-tag custom images, for example according to DCH repo branches such as `3.7`, `3.8`, `main`.

### Upgrading DCH
Here's a recommended sequence to upgrade:
- Install the new DCH version in a separate test cluster.
- Follow the steps to stay in sync with upstream DCH, rebuild the custom connector images.
- Test the custom connector images as shown above, and fix as necessary.
