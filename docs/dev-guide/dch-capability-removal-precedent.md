# Capability removal: Feature Store and Data Registry precedent

**Draft follow-up for review point 5. Runtime behavior is not implemented by this
document.** Readiness/singleton/placement fixes are tracked independently in
[DCH #562](https://github.com/opendatahub-io/data-connect-hub/pull/562); neither
that PR nor this draft is a merge prerequisite for Feast module operator #61.

Source review on 2026-12-01; this is not a live-cluster validation or an
implementation of DCH capability removal.

Reviewed revisions:

- `opendatahub-io/feast-module-operator`: `b0742627c5a6cccca27c46ad22eea2500f386240`
- `opendatahub-io/feast`: `0c81902f21108e36df4ea3a10ecde9e0962f0fa8`
- DCH integration proposal: Feast module operator PR #61, head
  `6d8795880a1776e3c233dfe3550ccfc1fd4f596b`

The module's ODH manifest provenance marker pins Feast `ef760a4d5b9e00bb2ea4d3124c556a9c9466a2ac`;
the source behavior described below was inspected on the current Feast fork
revision above. Matching release images still need separate verification.

## Disabling a capability while the module remains installed

The module writes `featureStoreEnabled` and `dataRegistryEnabled` to
`feast-capabilities-config` in the operator namespace. Capability changes also
change a deployment annotation to trigger a Feast operator rollout. Feast
watches the ConfigMap and gates application reconciliation on these flags.

- **Feature Store:** `FeatureStoreEnabled=false` sets `Ready=False` with
  `FeatureStoreDisabled`, sets phase `Failed`, and calls
  `CleanupStandardResources`. It deletes owned deployments, services, PVCs,
  routes, and NetworkPolicies; it does not delete the user's `FeatureStore` CR.
  Preserving the CR is not a promise to preserve every operand or PVC.
- **Data Registry:** `DataRegistryEnabled=false` calls
  `CleanupRejectedDataRegistry` and removes the discovery entry. Cleanup removes
  the owned deployment, service, route, configuration/CA ConfigMaps, relevant
  cluster RBAC, monitoring resources, and NetworkPolicies. It then releases the
  application's Data Registry finalizer. The user CR remains, reporting
  `Ready=False`, reason `DataRegistryDisabled`, phase `Failed`.

Sources:

- [Module capability configuration and rollout](https://github.com/opendatahub-io/feast-module-operator/blob/b0742627c5a6cccca27c46ad22eea2500f386240/internal/controller/feastoperator/feastoperator_capabilities.go)
- [Feast capability gates and ConfigMap finalizer](https://github.com/opendatahub-io/feast/blob/0c81902f21108e36df4ea3a10ecde9e0962f0fa8/infra/feast-operator/internal/controller/featurestore_controller.go)
- [Standard Feast cleanup](https://github.com/opendatahub-io/feast/blob/0c81902f21108e36df4ea3a10ecde9e0962f0fa8/infra/feast-operator/internal/controller/services/services.go)
- [Data Registry cleanup and application-finalizer release](https://github.com/opendatahub-io/feast/blob/0c81902f21108e36df4ea3a10ecde9e0962f0fa8/infra/feast-operator/internal/controller/services/data_registry.go)

## Removing the whole module

The module's `cleanupClusterResources` finalizer does not require users to
delete their application CRs:

1. Remove the namespace's Data Registry enabled label, preserving the namespace.
2. Write both capability flags as `false` and record a cleanup-start timestamp.
3. Trigger a Feast operator rollout, then request deletion of the capabilities
   ConfigMap while preserving its finalizers.
4. Wait for Feast to release `feast.dev/capabilities-config-cleanup`. Feast holds
   that finalizer until Data Registry application finalizers have been released
   following workload cleanup. This acknowledgment specifically checks Data
   Registry cleanup, not the disappearance of every standard Feast operand.
5. Release the module's ConfigMap finalizer and clean up module cluster RBAC.

The wait is bounded at **five minutes from the recorded cleanup-start time**.
On timeout the module emits `CapabilitiesCleanupTimeout` and proceeds, leaving
the stuck ConfigMap's Feast finalizer for manual recovery. This is a deliberate
availability-versus-cleanup tradeoff, not a guarantee that cleanup always
finishes before operator removal. Manual ConfigMap deletion without disabled
flags is distinguished from uninstall intent and does not trigger teardown.

Sources:

- [Module cleanup ordering](https://github.com/opendatahub-io/feast-module-operator/blob/b0742627c5a6cccca27c46ad22eea2500f386240/internal/controller/feastoperator/feastoperator_controller.go#L188-L243)
- [Disabled flags, bounded wait, and timeout warning](https://github.com/opendatahub-io/feast-module-operator/blob/b0742627c5a6cccca27c46ad22eea2500f386240/internal/controller/feastoperator/feastoperator_capabilities.go#L263-L389)

## Implication for DCH (proposal only)

To align with this precedent, Feast would signal explicit DCH disablement while
keeping dc-controller and its permissions available. DCH would stop provisioning,
explicitly delete managed operands/shared resources, and release its application
finalizer and singleton claim while preserving the DCS spec and administrator
database/credentials. It would report `Ready=False` with a capability-disabled
reason. Feast would wait for a cleanup acknowledgment, not for the DCS itself to
disappear, before removing the controller/RBAC.

The timeout/recovery policy, interrupted cleanup, configuration deletion without
disablement, re-enable behavior, and the no-application case need explicit
agreement and tests. ConfigMap absence alone must not be treated as disablement.

## Proposed cross-repository contract

These names are proposed integration points, not already supported settings.
They must be implemented together in DCH and the Feast module operator.

### Signal and acknowledgment

- Use the existing module-owned `opendatahub-dataconnecthub-config` ConfigMap in
  the DSC-selected application namespace as the durable coordination object.
- Add an explicit `capability.managementState` value (`Managed` or `Removed`).
  Missing configuration or a missing key must retain existing provisioning
  semantics; neither constitutes uninstall intent. An invalid value must report
  a configuration error rather than trigger destructive cleanup.
- While Managed, dc-controller registers its cleanup finalizer on this
  coordination object. The module must preserve that finalizer in its normal
  reconciliation and keep the ConfigMap available until cleanup is acknowledged.
- On Removed, the module retains dc-controller and its permissions until DCH
  has explicitly cleaned up and released its coordination-object finalizer.
  The same protocol must run from the module deletion finalizer, not only the
  normal capability-disabled reconcile path.
- Absence of an acknowledgment finalizer from an older controller must not be
  mistaken for successful cleanup by an updated controller. Define and test a
  protocol-version/registration check before relying on this handshake.
- A no-application installation must also acknowledge removal; cleanup cannot
  depend exclusively on events for existing DCS resources.

### DCH responsibilities

1. Observe explicit Removed intent before any manifest reconciliation. Continue
   to accept application deletion, including when configuration is unreadable.
2. Stop provisioning/registration/migration and suppress tenant/global binding
   recreation while disabled. Keeping the DCS alone must not keep serving
   resources or access grants alive through secondary controllers.
3. Explicitly delete the application's managed REST/Flight Deployments, Services,
   generated ConfigMaps, ServiceAccounts, NetworkPolicies, routing/grants,
   monitoring resources, initialization seeds, and applicable managed RBAC.
   Use ownership/UID checks; do not sweep arbitrary user objects by namespace.
4. Wait for cleanup to finish; preserve the application finalizer on errors.
   Clear migration markers only as needed for a later re-import, preserving the
   original connection/type source objects.
5. Remove the DCS cleanup finalizer and release its singleton claim after cleanup
   (integrating with #562 when it is available). Keep the DCS UID and spec,
   reporting `Ready=False` with `CapabilityDisabled`.
6. Release the coordination finalizer after all applicable instances are clean,
   including rejected/legacy instances with cleanup obligations.
7. On re-enable, re-register cleanup protection, reset bootstrap state as needed,
   and reconcile preserved CRs normally. A disabled DCS must not continuously
   regain its application finalizer before re-enable.

### Feast module operator responsibilities

1. Propagate explicit disablement before removing any DCH controller resource.
2. Keep the configuration, dc-controller Deployment, ServiceAccount, and RBAC
   available while cleanup is pending. Do not require a user-owned DCS deletion.
3. Wait for the current cleanup protocol acknowledgment, not DCS disappearance,
   then remove module-owned controller resources. Preserve DCS CRDs, the
   infrastructure namespace, and administrator-owned data/configuration.
4. If copying the existing five-minute timeout policy, measure from recorded
   teardown intent, emit a specific warning on timeout, and document the manual
   recovery path. Timeout is not successful cleanup and must not be presented as
   such. The policy requires agreement before implementation is considered ready.
5. Cover capability-only removal (Feast/DR remain installed) and full module/DSC
   removal, with idempotent behavior after controller/module restarts.

### Preservation contract

| Object/data | Capability removal |
| --- | --- |
| User DCS | Preserve UID and spec; report disabled status |
| PostgreSQL and connection/type records in it | Preserve; no database deletion or purge |
| Administrator-provided database configuration/credentials/certificates | Preserve |
| Tenant connection credential Secrets, including migrated legacy Secrets | Preserve; do not adopt them as DCS dependents |
| User-owned connection-type ConfigMaps | Preserve |
| Infrastructure namespace and DCH CRDs | Preserve |
| DCH serving workloads and application-managed supporting resources | Explicit cleanup |
| Controller-created initialization seeds | Clean up/reset so re-enable can bootstrap |

Today, deleting a DCS does not purge PostgreSQL or delete migrated connection
Secrets. Its finalizer clears synced annotations and deletes initialization-type
CRs. Capability removal must not silently become a connection-data deletion API.
Reusing the same database should retain existing records; a new database cannot
recover arbitrary DCH-native records solely from remaining Kubernetes Secrets.

## Implementation and validation checklist

- [ ] DCH: parse explicit management state; reject invalid values safely.
- [ ] DCH: coordination registration/finalizer and no-application acknowledgment.
- [ ] DCH: retryable, ownership-safe explicit cleanup with preserved DCS status.
- [ ] DCH: pause all secondary reconcilers that could recreate resources/access.
- [ ] DCH: release application cleanup obligations; support re-enable.
- [ ] Feast companion: signal/wait/remove in normal and deletion paths; replace
      the current user-owned-DCS teardown blocker.
- [ ] Decide/document timeout behavior and old-controller compatibility.
- [ ] Unit/envtest: partial failure, repeated reconcile, missing configuration,
      manual ConfigMap deletion without Removed intent, invalid configuration,
      no applications, rejected applications, interrupted cleanup, and re-enable.
- [ ] Tests assert preservation of DCS UID/spec, database credentials, tenant
      Secret UIDs/content, and user connection-type ConfigMaps.
- [ ] Coordinated cluster tests: capability disable/re-enable, full module/DSC
      removal, and Feature Store/DR remaining healthy during DCH-only removal.
- [ ] Refresh matching controller image and module source/bundle pins only after
      implementation and review; no claim that current release artifacts include
      this protocol.
