# Data Connect Hub Controller

Kubernetes operator for deploying and managing Data Connect Hub services
(rest-service, flight-service) on OpenShift / RHOAI clusters.

## Database prerequisite

An administrator must provision PostgreSQL and a `dch-database-config` Secret.
The Secret must be in the `DataConnectService` namespace and contain a
`secret-config.toml` key with the application's database configuration.
PostgreSQL may run elsewhere, provided it is reachable from the DCH services.
The controller does not provision PostgreSQL or generate database credentials.
This remains a prerequisite for the planned DSC integration as well.

If the Secret or required key is missing, the application reports
`Ready=False` and `ProvisioningSucceeded=False` with reason
`DatabaseSecretMissing`; it retries after the prerequisite is supplied.

## Custom Resource Status

The CR follows the ODH PlatformObject contract:

```yaml
status:
  phase: Ready
  conditions:
    - type: Ready
      status: "True"
    - type: ProvisioningSucceeded
      status: "True"
    - type: Degraded
      status: "False"
```

Readiness tracks the built-in REST and Flight Deployments, including their
desired replica counts, observed generations, ready replicas, and available
replicas. Deployment health changes trigger reconciliation without waiting for
the periodic resync. Missing or unready built-in workloads report `Ready=False`
with reason `WaitingForDeployments`. Initial startup remains `Progressing`; a
loss of built-in readiness after the application was Ready, a replica failure,
or an exceeded rollout deadline reports `Degraded=True` and phase `Error`.
Successful recovery clears degradation.

Custom connector deployments are checked separately: a broken entry never
blocks built-in readiness or built-in flight service registration, so OOB
connector discovery and connection-type audit always run. Once the built-in
services are ready, an unhealthy custom connector reports `Ready=True` with
`Degraded=True` — reason `CustomConnectorUnavailable` while its deployment is
pending or failed, `CustomConnectorError` when its resources failed to
reconcile, and `FlightRegistrationError` when its registration failed.
Reconciliation failures are isolated per entry: partial resources and any
existing flight-service registration for the failed entry are cleaned up,
while later entries continue. Successfully reconciled entries are assessed and
registered independently, gated on their own deployment readiness. Failed
entries and cleanup failures are aggregated into the `CustomConnectorError`
condition; one entry's failed registration does not stop the others, and those
failures are aggregated into the `FlightRegistrationError` condition.
Successful recovery clears the degradation. Removing an entry unregisters its
flight service and refreshes connection-type statuses; the refresh is retried
with the removal until it completes. `ProvisioningSucceeded=True` means manifests
were applied, not that the application is usable. Database connectivity is not
probed by the controller: an unreachable database is reflected through workload
readiness, not attributed to a database-specific error without evidence.

### Supported instance and namespace

Only **one DataConnectService per cluster** is supported. Additional CRs report
`Ready=False` with reason `MultipleInstancesNotSupported`; they do not provision
workloads or take ownership of the active instance's shared RBAC. The existing
REST workload owner is preserved during upgrades. A cluster-scoped singleton
claim (`ClusterRole/dch-application-owner`, with no rules or bindings) records
the active CR's UID across controller restarts and concurrent reconciliations.
Normal application deletion releases it after cleanup. Do not manually remove
the application's finalizer or claim to switch instances: let deletion finish
before creating a replacement. If finalizers were bypassed, clean up the old
instance before removing its stale claim.

In platform installations, the namespace containing the
`opendatahub-dataconnecthub-config` ConfigMap controlled by `FeastOperator` is the
allowed application namespace. A CR created elsewhere reports `Ready=False`
with reason `UnsupportedNamespace`, before database validation, finalizer
registration, or workload creation. DSC namespace overrides are respected
without hardcoded namespace names. Multiple module-owned configuration
namespaces are rejected as ambiguous. Standalone installations without a
module-owned configuration retain configurable placement (still singleton).

### Gateway configuration

| Platform | Gateway name | Namespace |
|----------|-------------|-----------|
| ODH | `odh-gateway` | `opendatahub` |
| RHOAI | `data-science-gateway` | `openshift-ingress` |

### Platform integration

The platform places DCH services in `odh-dch-infra` (ODH) or
`redhat-dch-infra` (RHOAI), overridable through
`spec.components.data.dataConnectHub.namespace` on the DSC. The controller
remains in the platform application namespace. The `dch-database-config` Secret
must be provisioned in the DCH infrastructure namespace; PostgreSQL may run
elsewhere if reachable from the DCH services.

`spec.gateway.routeNamespace` places every DCH HTTPRoute — the REST and
default flight services' route plus one route per customConnectors entry — in
the allowed application namespace. The controller sets explicit backend
namespaces, creates one named Service ReferenceGrant per backend, and cleans
up cross-namespace routes through its finalizer. Omission retains
same-namespace routing for standalone installs. The platform ConfigMap key
`gateway.routeNamespace` supplies the same default.

Legacy ODH connection Secrets stay in their tenant namespaces. Migration discovers
REST through the namespaced DCH CR and stores references to the original Secrets,
not credential copies in the infrastructure namespace.

The planned DSC integration uses the existing Data module
(`feast-module-operator`), not a separate DCH platform module. The platform
projects `spec.components.data.dataConnectHub` into the Data module CR;
the module installs `dc-controller` and its CRDs. Users create and own the
namespaced `DataConnectService` application CR and supply its database Secret.
The application reports its own health; Data module/DSC readiness tracks the
controller rollout, not application or database health. DCH does not write DSC
status.

The application controller already supports runtime metadata via the
`opendatahub-dataconnecthub-config` ConfigMap. It watches this ConfigMap and
reconciles applications on changes. Standalone users
can continue to supply this ConfigMap themselves. Gateway and authentication
settings can be supplied directly in the application CR spec.

### Capability removal

The coordinated protocol with Feast module operator #61 preserves user-owned
DataConnectService resources and connection data. The module writes
`capability.managementState: Removed` plus a fresh
`dataconnecthub.opendatahub.io/cleanup-request` annotation to its DCH ConfigMap.
DCH stops provisioning and fences secondary access/migration reconciles, then
explicitly deletes REST/Flight workloads and application-managed supporting
resources. It waits for foreground Deployment deletion and managed access grant
cleanup before releasing application finalizers and the singleton claim.

The DCS keeps its UID/spec and reports `Ready=False`, reason `CapabilityDisabled`,
phase `Disabled`. PostgreSQL and its connection/type records, administrator
database configuration and credentials, tenant connection Secrets, user
connection-type ConfigMaps, namespaces, and CRDs are preserved. Migration sync
markers and controller initialization seeds are reset for a later enablement.

DCH records the exact request in
`dataconnecthub.opendatahub.io/cleanup-acknowledged` and releases its ConfigMap
finalizer (`dataconnecthub.opendatahub.io/capability-cleanup`) only after cleanup.
The module retains dc-controller/configuration/RBAC until this acknowledgment,
then stops the controller's pods before removing configuration and controller
resources. Missing configuration, an invalid management state, a missing request
token, or an old acknowledgment cannot be treated as successful uninstall.
Manual configuration deletion without Removed intent does not trigger cleanup.
The no-application case also acknowledges removal. Re-enabling Managed resumes
normal application reconciliation against the retained database/credentials.

This protocol fails closed on cleanup errors or an incompatible/unavailable
controller; it does not automatically time out and abandon finalizers. It must
be delivered with the matching Feast implementation and tested controller image.

See the [onboarding plan](../docs/dev-guide/dsc-data-onboarding-plan.md) for
the proposed ownership contract, cross-repository work, and downstream image
onboarding. The shared-module integration is not yet implemented end to end.

## Development

```console
make build          # compile
make test           # unit + controller tests (envtest)
make lint           # golangci-lint
make generate       # regenerate deepcopy
make manifests      # regenerate CRD + RBAC
make test-e2e       # e2e tests (requires Kind)
```

### Running locally

```console
make install        # install CRD
make run            # run controller against your cluster
```

## License

Apache License 2.0
