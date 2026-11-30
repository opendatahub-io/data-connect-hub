# Data Connect Hub Controller

Kubernetes operator for deploying and managing Data Connect Hub services
(rest-service, flight-service) on OpenShift / RHOAI clusters.

## Database prerequisite

An administrator must provision PostgreSQL and a `dch-database-config` Secret.
The Secret must be in the `DataConnectService` namespace and contain a
`secret-config.toml` key with the application's database configuration.
PostgreSQL may run elsewhere, provided it is reachable from the DCH services.
The controller does not provision PostgreSQL directly. By default, the user
provides this Secret and the controller neither creates nor edits it.

> **Experimental — DO NOT MERGE:** The shared DatabaseClaim path below is not
> usable with DCH's current FIPS metadata-store build. DatabaseClaim supplies
> password credentials and server-CA trust, but not the client certificate/key
> needed by that build, which disables PostgreSQL password authentication.
> Continue using a manually provided certificate-authenticated Secret until
> the shared database service and DCH support claim-issued client identities.

To use the optional shared database service, create the application with
`spec.createDatabaseClaim: true`. When DatabaseService is installed and Ready,
dc-controller creates a `DatabaseClaim` in the application namespace and waits
for its credentials Secret. It then creates and refreshes its own
`dch-database-config` using those credentials. The default provider supplies
the database; no separate PostgreSQL installation is required. An existing
user-owned `dch-database-config` is a conflict, never silently adopted.
Credentials are checked on each application reconcile (about every five minutes
when Ready). Changes to the derived Secret roll REST and Flight via the
existing pod-template content hash. Deleting the application deletes its claim
and generated Secrets through owner references; the database itself is retained
by default. Use an independent, manually provided Secret if the shared database
service is not appropriate.

For example, after enabling the shared database service and the DCH controller:

```yaml
apiVersion: dataconnecthub.opendatahub.io/v1alpha1
kind: DataConnectService
metadata:
  name: my-dch
  namespace: odh-dch-infra
spec:
  createDatabaseClaim: true
```

This requests a dedicated database on the selected default provider. Providers
that do not permit database creation cannot fulfill the claim; inspect the
`DatabaseClaim` status and choose an appropriate provider or supply the manual
Secret instead. Never enable this flag on an existing application expecting to
retain its previous metadata without an explicit database migration.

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

`spec.gateway.routeNamespace` places the HTTPRoute in the allowed application
namespace. The controller sets explicit backend namespaces, creates one named
Service ReferenceGrant per backend, and cleans up cross-namespace routes through
its finalizer. Omission retains same-namespace routing for standalone installs.
The platform ConfigMap key `gateway.routeNamespace` supplies the same default.

Legacy ODH connection Secrets stay in their tenant namespaces. Migration discovers
REST through the namespaced DCH CR and stores references to the original Secrets,
not credential copies in the infrastructure namespace.

The planned DSC integration uses the existing Data module
(`feast-module-operator`), not a separate DCH platform module. The platform
projects `spec.components.data.dataConnectHub` into the Data module CR;
the module installs `dc-controller` and creates its namespaced
`DataConnectService` application CR. The application reports its own status;
the Data module aggregates it for the platform. DCH does not write DSC status.

The application controller already supports runtime metadata via the
`opendatahub-dataconnecthub-config` ConfigMap. It watches this ConfigMap and
reconciles applications in the same namespace on changes. Standalone users
can continue to supply this ConfigMap themselves. Gateway and authentication
settings can be supplied directly in the application CR spec.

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
