# CI Scripts

Scripts that provision the e2e test cluster on Kind, driven by
[`.github/workflows/e2e-test.yml`](../../.github/workflows/e2e-test.yml).
Shared variables and helpers live in `lib.sh`; every namespace below is a
`lib.sh` variable and can be overridden via environment variables.

| Script | Purpose |
|--------|---------|
| `setup-kind.sh` | Stage 1: create the Kind cluster, install Gateway API CRDs and Istio, deploy the ingress Gateway. |
| `deploy-dch.sh` | Stage 2: build images, load them into Kind, install the platform Auth CRD and CR, create the FeastOperator stub and platform ConfigMap, deploy DCH, verify the cross-namespace HTTPRoute, and deploy the tenant datasources. |
| `run-tests.sh` | Stage 3: generate the e2e env config and run the e2e suite. |
| `run-disabled-connector-test.sh` | Verify CRUD and ingestion behavior for a disabled connector. |
| `lib.sh` | Shared variables and helpers; sourced by the other scripts. |

## Namespace layout

The test cluster mirrors the namespace layout of an ODH install through the DataScienceCluster (`spec.components.data.dataConnectHub`), using the ODH default names. Kind runs no opendatahub-operator or feast-module-operator, so the scripts create what those operators would: the namespaces, a FeastOperator CR (from a minimal CRD) and the platform ConfigMap it owns, and a Helm install of dc-controller in the applications namespace.

| Namespace | ODH role | Components |
| --------- | -------- | ---------- |
| `istio-system` | (Kind only) | istio-base, istiod |
| `openshift-ingress` | gateway namespace | Gateway `data-science-gateway` (routes allowed only from this and the applications namespace), TLS secret, gateway options ConfigMap, gateway pod and Service |
| `opendatahub` | applications namespace | dc-controller-manager, rest-service CA ConfigMap, DCH HTTPRoute |
| `odh-dch-infra` | DCH infra namespace | platform ConfigMap `opendatahub-dataconnecthub-config` (owned by FeastOperator `default-feastoperator`), DataConnectService `default-dataconnectservice`, system PostgreSQL, `dch-database-config` Secret, flight-service, rest-service, TLS secrets, ReferenceGrants, NetworkPolicies, out-of-box connection types, Istio DestinationRules, metrics NodePorts |
| `opendatahub-monitoring` | monitoring namespace | metrics scraper pods created by the e2e tests |
| `dch-observability` | (Kind only) | OTEL collector, Jaeger, Jaeger query NodePort |
| `dch-tenant` | tenant namespace | PostgreSQL, Neo4j, Elasticsearch, Milvus, SeaweedFS (S3), legacy connection fixtures |

Differences from a DSC install: there is no operator namespace, the FeastOperator CR is a stub that nothing reconciles, the Gateway is Istio rather than the OpenShift gateway controller, and service TLS certificates are self-signed by the scripts instead of issued by service-ca.
