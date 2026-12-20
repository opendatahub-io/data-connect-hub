# Tenant-scoped legacy connection import: implementation and validation plan

Status: code and delegated regression-test updates complete in isolated DCH/Feast
worktrees; local Go/envtest1.36.2, lint, rendering and RBAC checks passed. No cluster
builds, deployment changes, or PR updates have been performed for this candidate. See
`../../HANDOFF-tenant-migration.md` and `tenant-scoped-migration-testing.md`.

## Agreed scope

- Opt in with the existing Namespace label
  `dataconnecthub.opendatahub.io/tenant=true`.
- Automatically import eligible legacy connection Secrets in that namespace.
- Keep the original Secret, credentials, and `synced` annotation behavior.
- Use a **Role and RoleBinding in each tenant namespace**, not a migration
  ClusterRole or ClusterRoleBinding.
- Migration Secret verbs: `get`, `list`, `patch`; no `watch`, `create`, `update`,
  or `delete`. Use periodic namespace-scoped scans to discover later connections.
- Do not add connection/data deletion when a tenant namespace disappears. Retain
  normal managed-access revocation on label removal and Kubernetes namespace GC.
- Preserve the existing DCH capability-removal handshake and connection data.
- Keep REST/Flight's existing separate access model. Converting their roles to
  namespaced Roles is not part of this change.

## Desired authorization model

Proposed runtime names (final names must be pinned by rendering tests):

| Object | Scope | Subject / permissions |
| --- | --- | --- |
| `dch-controller-migration` Role | Each opted-in tenant | Secrets `get/list/patch` |
| Matching RoleBinding | Same tenant | dc-controller SA in the controller namespace |
| `dch-controller-infrastructure-secret-reader` Role | Selected DCS application namespace | Secret `get` needed for database validation and mounted-config hashing |
| Matching infrastructure RoleBinding | Same application namespace | dc-controller SA |
| Existing REST tenant binding | Each opted-in tenant | REST SA, unchanged connection-credential permissions |

Remove direct core `secrets` rules from the cluster-bound dc-controller manager
ClusterRole. Keep its other required cluster permissions and ClusterRoleBinding.

Bootstrap the runtime Roles with ordinary Role/RoleBinding management permissions
and **named `bind` and `escalate` on `roles`**, restricted with `resourceNames` to
the migration and infrastructure-reader names. `escalate` permits defining those
roles without already possessing their Secret permissions; `bind` permits
assigning them. Restrict mutation names where Kubernetes supports it; Role and
RoleBinding creation cannot generally be name-restricted using `resourceNames`.
Do not take over pre-existing administrator-owned objects.

Creation uses named server-side apply for Roles, rather than collection POST:
Kubernetes' escalation authorization uses the API request's resource name, which
is absent on a collection POST. The same applies to bootstrap of operand
Secret-containing ClusterRoles. Real API-server tests must verify these paths.

The controller also installs existing Secret-containing operand ClusterRoles.
Replace its former direct Secret permissions with the required exact-name
delegation: `escalate` for the REST/Flight Secret-access and Secret-export
ClusterRoles it installs, and `bind` for the REST/Flight Secret-access roles it
assigns. Preserve unrelated existing authorization and global-tenant behavior.

These delegation grants trust controller code to honor the tenant label; they
are not an RBAC/admission policy enforcing namespace labels. An unlabelled
namespace must have no direct Secret grant in the normal reconciled state.

## DCH implementation

### 1. Tenant onboarding and runtime identity

Extend `dc-controller/internal/controller/tenant_namespace_controller.go`:

1. Check the namespace label and live selected DCS/capability state.
2. Ensure REST's existing binding independently of migration progress.
3. Create/repair the migration Role, then its RoleBinding to dc-controller's SA.
4. Scan only that namespace after access is available. Retry authorization
   propagation delays instead of requiring a second manual label operation.
5. Rescan on a bounded interval, including namespaces labelled before startup,
   so later legacy Secrets are discovered without a Secret watch.

Expose the actual controller SA name to runtime code for both Kustomize and Helm
installs; the controller SA is not REST's SA and does not necessarily share the
DCS namespace. Do not hard-code the Feast installation's rendered SA name.

Manage Role and RoleBinding drift/conflicts using existing managed-resource
patterns. Ensure RoleBinding change events do not create an unbounded scan loop.
No destructive adoption or cross-namespace DCS owner references.

### 2. Migration processing and Secret clients

Refactor `dc-controller/internal/controller/secret_watcher_controller.go` into
namespace-scoped processing:

- Remove its global Secret `For(...)` registration from `dc-controller/cmd/main.go`.
- Use direct API reads, explicit namespace and Dashboard label selectors, list
  pagination, bounded work, and cancellation. Never use `NamespaceAll`.
- Ensure typed Secret reads bypass the shared cache, including infrastructure
  reads, so an incidental `Get` cannot start a global Secret informer.
- Retain the connection-type-ref eligibility check, type resolution, original
  Secret reference, and synced-annotation patch. Respect existing annotations.
- Retry transient REST/RBAC failures and missing connection types; surface
  persistent errors through useful namespace Events/logs without exposing data.
- Confirm existing conflict handling remains safe and imports remain idempotent.
  No new REST API is planned unless testing reveals a specific correctness gap.

Keep existing connection-type ConfigMap import semantics initially. Do not gate
platform connection-type ConfigMaps on the user-namespace tenant label. Test
built-in aliases and custom connection-type visibility separately.

### 3. Infrastructure and role installation

Before reading the selected DCS's database/mounted Secrets, ensure the narrow
infrastructure-reader Role and binding in its namespace. Use direct `get`
requests; do not introduce list/watch or Secret writes there for migration.

Audit `resources.go`, generated RBAC markers, the Kustomize manager configuration,
and `dc-controller/charts/templates/` together. No current rendered Secret object
requires retaining broad Secret create/delete merely for role delegation.

### 4. Uninstall compatibility

`clearSyncedAnnotations` currently lists Secrets cluster-wide and is called by
both application finalization and capability cleanup. Replace that sweep with
namespace-scoped cleanup of previously provisioned migration namespaces.

- Preserve access until annotation cleanup completes; revoke migration bindings
  and remove managed Roles only afterwards.
- Find provisioned namespaces through namespace/RBAC metadata, not a global
  Secret discovery request.
- Preserve user DCSs, database Secrets, credential contents, and connection rows.
- Never recreate migration access after the capability cleanup fence is active.
- Distinguish "removing, cleanup still needs access" from "fully removed" in
  tenant reconciliation. Today `firstDataConnectService` returns no live service
  during capability removal or DCS deletion; copying the REST binding's immediate
  removal path would revoke migration access before annotation cleanup. The
  shared lock alone does not establish the required ordering between controllers.
- Include the new managed Roles/bindings in cleanup inventory and completion
  checks. `deleteApplicationOperands` currently omits namespaced Roles and
  RoleBindings; cover DCS-owned infrastructure grants as well as cross-namespace
  migration grants, without deleting administrator-owned access.
- Leave out-of-scope historical annotations in non-opted-in namespaces alone;
  documenting that is preferable to retaining a cluster-wide cleanup grant.
- Preserve full removal/re-enable behavior and request/acknowledgment ordering.

### 5. Tests and documentation

Update controller, namespace migration, resources, RBAC, and capability-cleanup
tests. Replace tests requiring broad Secret verbs with explicit negative
assertions. Cover Helm and Kustomize rendered names, controller-SA identity,
infrastructure namespace overrides, and Secret-cache configuration.

Document the opt-in behavior, automatic rescans, and the fact that installation
no longer imports unlabelled projects. Namespace labelling is the only new
migration action for administrators; it can be part of project onboarding.
Do not silently label all projects. UI automation is a separate integration.

## Feast module operator and PR #66

Use the existing review checkout based on PR #66. Do not publish changes yet.

1. Generate the DCH controller bundle from the tested DCH candidate, using
   `DCH_SOURCE_DIR` for local validation, not hand-edited generated YAML.
2. The desired `config/manifests/dataconnecthub/rbac/role.yaml` diff removes the
   broad Secret rule and adds named Role delegation/management instead. Runtime
   tenant Roles are created by dc-controller; Feast does not need direct Secret
   mutation permissions to create them.
3. Verify that Feast's existing named `bind/escalate` on
   `dc-controller-manager-role` authorizes installing the changed manager role.
   Do not expand Feast's direct Secret grants. Adjust other delegation only if
   a specific installed object requires it.
4. Update `hack/verify-rbac/main_test.go`: currently it positively requires the
   bundled controller's Secret create/delete/get/list/patch/watch. Assert their
   removal and exact-name delegation instead. Keep the regression forbidding
   Secret mutations on Feast's own SA.
5. Regenerate Feast source RBAC/chart if needed and test rendering, provenance,
   content hashes, ownership, and capability removal.
6. After DCH source is published at an immutable candidate/accepted commit,
   update #66's source pin and regenerate the bundle reproducibly. Preserve ODH
   and RHOAI repository distinctions; do not pin a downstream SHA until available.

The visible review outcome is no direct Secret rule in the bundled dc-controller
manager ClusterRole. The manager ClusterRoleBinding remains for other duties.
Existing shared Feast/DR Secret read permissions are outside this change.

## ODH operator

PR #4356 is merged; its existing Data handler already forwards DCH image/config
settings. No new DSC API, Platform module, or tenant-migration controller is
planned. Refresh the Feast chart/image and DCH images in `manifests-config.yaml`
and generated delivery artifacts after matching accepted artifacts exist.

For pre-review testing, overlay the newly generated Feast chart locally and use
our five build digests, rather than committing personal image defaults or
misrepresenting an older image as matching new source.

## Local and integration test matrix

Run generation, formatting, lint, unit/envtest suites, Helm lint/render,
Kustomize rendering, Feast RBAC verification, and focused ODH Data-handler/API
tests. Fake-client success is not proof of Kubernetes RBAC authorization.

| Test | Required result |
| --- | --- |
| Unlabelled B with eligible Secret | No migration Role/binding, no import/annotation, direct controller Secret read/patch denied |
| Label A after DCS starts | Automatic Role + binding and import; REST SA distinct from controller SA |
| A labelled before startup/DCS | Eventually reconciles without relabelling |
| Later Secret in A | Imported by periodic scan, no global Secret watch |
| Existing synced Secret / restart | No duplicate import; annotation retained |
| Missing type or unavailable REST | Bounded retries, then automatic recovery |
| RBAC propagation, missing/drifted binding | Repaired/retried without manual grants |
| Administrator-owned conflicting Role/binding | Left unchanged; visible error |
| Namespaced permissions | Controller get/list/patch allowed in A, denied in untouched B; create/delete/update/watch denied in A |
| Cluster permissions | Controller cluster-wide Secret list/watch denied; no direct Secret manager rule |
| Delegation | Expected named Role bind/escalate succeeds; unrelated role names in an otherwise unauthorized namespace do not |
| Infrastructure | DB/TLS validation succeeds with application-namespace read-only grant, including override namespace |
| Connection types | Built-in and custom types remain resolvable under their existing scope |
| Persistence | Original Secret UIDs/data hashes and connection references preserved |
| Cleanup/re-enable | Namespace-scoped annotation cleanup precedes migration access removal; no stuck finalizers or new credential deletion |
| Existing APIs | REST inline/export, Flight/SDK, isolation, placement and readiness regressions pass |

For live tests, use the actual controller identity and newly managed grants, not
admin-executed requests masquerading as successful controller provisioning. Record
existing user grants separately so they do not hide missing product permissions.

## Cluster validation: follow the Desktop manual checklist

Read `~/Desktop/dch-test-plan.md` (the requested `test-dch-plan.md` does not exist),
its detailed manual reference, and the previous run's handoff/checkpoint/evidence.
The old run is historical evidence, not validation of these new sources. Its
latest handoff records an installation left running for viewing, not an empty
cluster; recheck live state later rather than assuming it is unchanged.

The checklist's target is
`https://api.dch-dsc-angad.lz8c.p3.openshiftapps.com:443`.
Confirm this exact server before mutations; do not infer the target from the
similar conversational cluster name `dsc-dch-angad`.

### Phase A: new run and five image builds

- Allocate a new dated run root and isolated kubeconfig. Freeze our new DCH/Feast/
  ODH candidate commits and matching guide revision; replace the historical
  #562/#61/#4356-head assumptions with an explicit current source matrix.
- Preserve old evidence. Store credentials, snapshots and raw logs in mode-0700
  `private/`; never include them in chat or build contexts.
- Capture existing BuildConfig recipes afresh. Use new per-run Binary/no-trigger
  builds, archived source contexts, accurate provenance labels and amd64 images.
- Submit DCH controller/REST/Flight independently in parallel, then Feast, then
  RHOAI. Download pinned RHOAI dependencies alongside the initial builds.
- For Feast use the frozen DCH bundle; verify the chart/RBAC. For RHOAI preserve
  unrelated downloaded dependencies and replace only `opt/charts/data`; set
  `image.fullRef` to the new Feast digest and retain `BUILD_TYPE=LOCAL` and
  `USE_LOCAL=true`.
- Verify all five Builds Complete, image source labels and immutable digests.
  Retain controller defaults of 192MiB Go / 128Mi request / 256Mi limit and remove
  inherited build-strategy `GOMEMLIMIT=3GiB`.
- Freeze `evidence/install-candidate.json`. No uninstall before this gate passes.

### Phase B: snapshot and approved normal uninstall

- Preserve the build namespace, `dch-op-tenant-a`, PostgreSQL, eight protected
  migration fixtures, unrelated operators and user-created RBAC.
- Snapshot restoration inputs and inventory all four RBAC kinds by UID, owners,
  labels, subjects and roleRef. Record fixture UID/data hashes privately.
- Obtain phase-specific approval for the exact destructive scope; old run
  approvals and shared-monitoring exceptions are not blanket new authorization.
- Follow old DCS -> DSC/module -> DSCI/Platform/Monitoring -> OLM -> approved
  namespaces, keeping owning controllers alive for their finalizers.
- No prefix/bulk deletion, forced product finalizers, admission bypass or silent
  repair. Stop on unexplained leftovers; do not reinstall over stale RBAC.

### Phase C: fresh install through the complete operator chain

- Restore manual-approval OLM installation; verify CSV/bundle and set test digests
  consistently in Subscription, CSV and Deployment. Inspect actual Pod imageIDs.
- Use current matching DSC schemas while preserving webhook/CA/storage settings.
- Enable Feast/DR/DCH through DSC. Verify current DataReady before a user DCS or
  metadata DB exists; do not manually install tenant grants to rescue provisioning.
- Follow the guide for certificate-authenticated metadata PostgreSQL, user DCS,
  trusted external TLS/h2 and named-Service ReferenceGrants.

### Phase D: tenant RBAC proof and full regression

- Add disposable A/B fixtures: A labelled, B initially unlabelled. Prove direct
  denied permissions and no B import, then label B and prove automatic onboarding.
- Exercise later Secrets, startup/restart and retry recovery. Keep protected
  fixtures intact; inspect/approve their label changes if required for import.
- Re-run the Desktop matrix: external REST/Flight exact rows/prompt, genuine
  authorization denials, four legacy records, placement/ownership, replica
  preservation, DB-negative recovery, v2/v3 compatibility, held DCH removal,
  re-enable with original IDs, memory observation and normal full cleanup.
- Existing Flight Secret-read setup remains separate; record its explicit
  narrow grants rather than claiming migration automatically grants Flight access.
- No FIPS or S3/OCI/URI backend-query claims without actually testing them.
- Record PASS/FAIL/NOT RUN with timestamps and evidence; update handoff/checkpoint
  after each phase. Review results before posting claims or updating PR #66.

## Second-pass code audit: concrete change locations

### DCH: required implementation/configuration changes

| File / area | Change |
| --- | --- |
| `dc-controller/cmd/main.go` | Remove global Secret watcher setup; disable Secret client caching; pass actual controller identity and direct Secret access into reconciliation |
| `dc-controller/internal/controller/tenant_namespace_controller.go` | Provision migration Role/binding, enqueue periodic namespaced scans, recognize both managed resource kinds and preserve cleanup ordering |
| `dc-controller/internal/controller/secret_watcher_controller.go` | Refactor Secret-event reconciliation into reusable namespaced import processing; retain eligibility, references and annotations |
| `dc-controller/internal/controller/dataconnectservice_controller.go` | Provision infrastructure access after placement/singleton checks but **before** Phase 1 database validation; replace broad Secret RBAC markers; update finalization |
| `dc-controller/internal/controller/resources.go` | Change both database validation and mounted-Secret hashing to explicit direct reads; retain existing manifest/Secret ownership behavior |
| `dc-controller/internal/controller/capability_cleanup.go` | Split/reorder grant removal and annotation cleanup; inventory/wait for runtime Roles and bindings as well as existing resources |
| `dc-controller/internal/controller/global_namespace_controller.go` | Correct RBAC delegation markers/comments: binding existing REST/Flight Secret roles can no longer rely on held cluster-wide Secret permissions; no change to global namespace selection |
| `dc-controller/config/manager/manager.yaml`, `config/default/kustomization.yaml` | Supply the correctly rendered controller SA name for self-bindings, not a hard-coded installation name |
| `dc-controller/config/rbac/role.yaml` | Regenerate from markers: remove core Secret rules, add exact-name Role delegation and required operand-role delegation |
| `dc-controller/charts/templates/rbac.yaml`, `deployment.yaml` | Mirror permissions and controller identity for standalone Helm installs |
| Controller/RBAC/namespace/resources/capability-cleanup tests | Change positive broad-Secret assertions to negative ones; add startup, propagation, ordering, custom namespace and real-SA tests |
| `docs/user-guide/auth.md`, onboarding guide and this plan | Explain per-tenant import and rescans without implying REST bindings authorize the controller |

Introduce focused helper files if useful rather than putting all runtime Role
provisioning into the namespace reconciler. No DCH CRD, Rust service, SDK, or
metadata schema change is expected for this RBAC/migration design.

Database validation currently happens before operand manifests are applied.
Provisioning infrastructure access only as part of operand rendering would
therefore deadlock startup. A rejected/wrong-namespace DCS must not receive those
grants: placement and singleton validation still come first.

Connection type visibility is tenant or configured-global-tenant scoped in the
metadata store. Test a custom type in the tenant and in the configured DCH global
type namespace explicitly; do not assume importing a ConfigMap from some other
namespace makes that type visible everywhere. Treat any existing cross-namespace
custom-type incompatibility as a separately identified issue, not an implicit
scope expansion of this permission change.

### Feast: required versus regression-only

- Required: `hack/scripts/get-dch-manifests.sh`, generated DCH bundle/provenance/
  digest, `hack/verify-rbac/main_test.go`, and DCH rendering regression tests in
  `internal/controller/feastoperator/feastoperator_dataconnecthub_test.go`.
- Existing `feastoperator_controller.go` markers already delegate
  `bind/escalate` on the exact `dc-controller-manager-role`. This covers
  installation of that role's new named `roles` permissions: Feast does not
  itself need to acquire migration Secret access or every nested permission.
  Confirm this against the API server before changing Feast's own role/chart.
- The DCH renderer generically applies the bundled Deployment and RBAC, and
  preserves additional manager env variables. No migration logic belongs there.
- `feastoperator_dch_removal.go` already waits for the explicit controller cleanup
  acknowledgment. Preserve that protocol and extend its regression evidence;
  do not move tenant Role cleanup into Feast's namespace-scoped cache/GC.
- `pkg/manager/manager.go` already disables Secret caching. The Secret cache fix
  is needed in DCH's manager, not copied unnecessarily into Feast.
- Regenerate/check Feast's chart; a source-policy/chart change is only needed if
  it actually changes, not simply because the embedded DCH bundle changed.
- CI force-fetches pinned sources in `.github/workflows/ci.yaml`. A local
  `DCH_SOURCE_DIR` overlay is valid test input, but a published #66 update must
  pin a remotely available source and reproduce the checked-in bundle.

### ODH: delivery changes, no new runtime authorization

- `internal/controller/modules/data/handler.go` already forwards controller,
  REST and Flight images and existing DCH settings; keep its behavior/API intact.
- `internal/controller/datasciencecluster/kubebuilder_rbac.go` already grants
  the platform installer `bind/escalate` on Roles/ClusterRoles. No additional
  DCH Secret or installer privilege is needed for this plan.
- Required delivery refresh: Data chart source and relevant immutable images in
  `manifests-config.yaml`, plus resulting manager/CSV artifacts where generation
  changes them. Keep existing DSC conversion/admission/Data-handler tests as
  regression checks, rather than rewriting them for tenant migration.
- For the manual candidate, `Dockerfiles/rhoai.Dockerfile` already supports
  `BUILD_TYPE=LOCAL` and `USE_LOCAL=true` to retain our local Data chart. No
  Dockerfile change or new top-level Data module is needed.

## Delivery order

1. Implement DCH and local regressions; prepare matching local Feast/ODH artifacts.
2. Build and validate the five-source candidate on the approved cluster.
3. Publish the DCH change and immutable source reference for review.
4. Update existing Feast PR #66 with the reproducible narrowed bundle and tests;
   state its dependency on the DCH change. Do not hand-edit the bundle to hide
   permissions or claim it is based on a merged commit before that is true.
5. Refresh ODH accepted chart/image pins after the matching Feast/DCH artifacts
   are available, preserving upstream/downstream promotion order.
