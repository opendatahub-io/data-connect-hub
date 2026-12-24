# E2E Tests

End-to-end tests for Data Connect Hub, driven by the Python SDK against a live deployment.

## 1. Prerequisites

- A running DCH deployment (Kind, OpenShift, or any Kubernetes cluster)
- `kubectl` configured and pointing at the target cluster
- Python 3.11+

## 2. Setup & Run

```bash
cd /path/to/data-connect-hub

# 1. Find the gateway host. REST and Flight are served on the same
#    host:port, so one value covers both.
DCH_NS=dch   # namespace where DCH services run
oc get route -n openshift-ingress data-science-gateway -o jsonpath='{.spec.host}'   # RHOAI
# oc get route -n opendatahub odh-gateway -o jsonpath='{.spec.host}'                # ODH

kubectl port-forward -n $DCH_NS svc/dch-flight-service 19090:9090 &  # Flight metrics (optional)
kubectl port-forward -n $DCH_NS svc/dch-rest-service 19091:9090 &    # REST metrics (optional)

# 2. Copy the example config and fill in your values
cp e2e/env.example e2e/env.local
vi e2e/env.local

# 3. Run (installs deps, prepares K8s resources, runs pytest)
./e2e/run-e2e.sh e2e/env.local
```

To pass extra pytest arguments:

```bash
./e2e/run-e2e.sh e2e/env.local -k test_health
./e2e/run-e2e.sh e2e/env.local --tb=short -x
```

Audit-log tests run against the deployed `DataConnectService`, which has
`spec.audit.enabled: true` by default. Set `DCH_AUDIT_ENABLED=false` in
`env.local` only when audit logging is explicitly disabled on the deployment,
then run `./e2e/run-e2e.sh e2e/env.local -k audit`. These tests read pod logs
from `DCH_SERVICE_NAMESPACE` using the current `kubectl` context. Tests
asserting the `audit.query` field additionally require
`spec.audit.logQueries: true` on the deployed `DataConnectService` and
`DCH_AUDIT_LOG_QUERIES=true` in `env.local`.

The runner labels `DCH_TENANT_ID` (and the neighbor tenant) with `dataconnecthub.opendatahub.io/tenant=true` and waits for the dc-controller to reconcile the tenant-local `dch-rest-service-secret-access` RoleBinding into each of them. That binding grants the REST ServiceAccount `get`, `create`, `patch`, and `delete` on secrets in the namespace for inline credentials, failed-creation cleanup, readiness, and export — the runner no longer creates it by hand. The runner does grant Flight read access to configured connector secrets. Service RBAC setup runs even when `DCH_AUTH_TOKEN` is supplied; the Kubernetes identity running the script must be allowed to create the Roles and RoleBindings and grant their referenced permissions. The runner also binds the `dch-e2e-persona-secret-reader` ServiceAccount to `dch-read-write` and `dch-secret-export` plus `get` on the PG connector secret, so export tests cover both outcomes of the service-side secret access check.

For tenancy tests (`tests/test_tenancy.py`), the runner also creates the neighbor tenant namespace `DCH_NEIGHBOR_TENANT_ID` (default `dch-e2e-neighbor`), labels it as a DCH tenant so the controller reconciles the REST ServiceAccount secret access there, and grants the e2e user the same `dch-read-write` and `dch-secret-export` access. Tests create resources in `DCH_TENANT_ID` and access them with `X-Tenant-Id` set to the neighbor tenant, so any leak comes from missing tenant scoping rather than missing RBAC. The out-of-box connection types belong to `DCH_SERVICE_NAMESPACE`, and tests read every one of them from both tenants, so the runner requires `DCH_TENANT_ID` and `DCH_NEIGHBOR_TENANT_ID` to differ from it. When `DCH_AUTH_TOKEN` is supplied, grant that identity the same roles in the neighbor tenant.

For permission tests (`tests/test_rbac.py`), the runner creates five more persona ServiceAccounts in `DCH_TENANT_ID`, each holding a fixed slice of the `dataconnecthub.opendatahub.io` resources defined in ODH-ADR-0001: `dch-e2e-persona-reader` (bound to `dch-read`), `dch-e2e-persona-metadata-only` (`get` on `data-connections` and `data-connection-types`, no `data-store`), `dch-e2e-persona-data-store-only` (`get` on `data-store` only), `dch-e2e-persona-connections-only` (`get` and `create` on `data-connections` only), and `dch-e2e-persona-types-only` (`get` and `create` on `data-connection-types` only). The tests check that each REST endpoint and Flight enforce the resource and verb the ADR assigns to them. Supply `DCH_PERSONA_READER_AUTH_TOKEN`, `DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN`, `DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN`, `DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN`, or `DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN` to use existing identities with the same permissions instead.

The permission tests also cover access granted through a group. The runner creates the namespace `DCH_GROUP_MEMBER_NAMESPACE` (default `dch-e2e-group-member`) with the `dch-e2e-persona-group-member` ServiceAccount, and binds the group `system:serviceaccounts:<DCH_GROUP_MEMBER_NAMESPACE>` in `DCH_TENANT_ID` to `dch-read-write`, `dch-secret-export`, and `get` on the PG connector secret. The ServiceAccount has no binding of its own, so the tests prove that kube-rbac-proxy, Flight, and the REST service-side secret check of the export endpoint all honor group membership. `DCH_GROUP_MEMBER_NAMESPACE` must not hold any other e2e identity, because every ServiceAccount in it receives these grants. Supply `DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN` to use an existing identity that holds the same permissions through a group only.

For global namespace tests (`tests/test_global_namespace.py`), the runner creates `DCH_GLOBAL_NAMESPACE` (default `dch-e2e-global`) and grants the e2e user `dch-read-write` there, but only when the platform `Auth` CR named `auth` exists. dc-controller enables global namespaces only when the Auth CRD is installed before it starts; `hack/ci/deploy-dch.sh` installs both for CI. The tests label the namespace, check the RoleBindings dc-controller creates from the Auth CR groups, check that a connection type there is neither visible to nor usable from the tenant, ingest through a global connection as the denied user (only when `allowedGroups` includes `system:authenticated`), and remove the label again. A label change only adds or removes RoleBindings and does not roll the REST or Flight Deployments; the tests wait for the RoleBindings. When `DCH_AUTH_TOKEN` is supplied, grant that identity `dch-read-write` in `DCH_GLOBAL_NAMESPACE`.

The DCH controller must install the predefined ClusterRoles before running the suite. The REST ServiceAccount's tenant RoleBinding is reconciled by the dc-controller from the tenant label; user and persona RoleBindings, and the Flight secret-read Role, are created by the runner. Passing E2E tests does not establish secret access in other tenants. See [REST service secret permissions](../docs/user-guide/auth.md#23-grant-rest-service-permission-to-manage-connection-secrets) for tenant setup and [troubleshooting](../docs/user-guide/auth.md#4-troubleshooting) for permission failures.

## 3. Flight stream cleanup

The isolated Kind CI job runs `hack/ci/run-stream-idle-test.sh` after the default suite. It sets a 5-second `readTimeout` for PostgreSQL, S3, Elasticsearch and Neo4j. The tests cover stalled reads with the default PostgreSQL statement timeout and with `requestTimeout: 0s`, cancellation, slow readers that keep making progress, buffered results, a paused 64 MiB S3 download, and Elasticsearch PIT and Neo4j transaction cleanup after an idle timeout or cancellation. The script restores the original connector settings on exit.

## 4. Important Files and Directories

| Path | Purpose |
|------|---------|
| `e2e/env.example` | Template for required and optional E2E settings. |
| `e2e/run-e2e.sh` | Installs test dependencies, prepares the E2E environment, and runs the default suite. |
| `e2e/tests/` | Default E2E suite, run by `e2e/run-e2e.sh`. |
| `e2e/scenarios/` | Optional deployment-state or operational scenarios. Not run by `e2e/run-e2e.sh`; run separately after preparing prerequisites with `e2e/.venv/bin/pytest e2e/scenarios/ -v`. |
