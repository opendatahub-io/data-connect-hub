# Tenant-scoped migration: testing plan

Use this alongside `tenant-scoped-migration-plan.md` and the authoritative manual
cluster checklist at `~/Desktop/dch-test-plan.md`. This is a plan, not a record
that any live-cluster test passed.

## 1. Freeze the code and review the bundle

Worktrees:

- DCH: `/Users/angsingh/data-connect-hub-migration-tenant-review`, branch
  `fix/tenant-scoped-migration-rbac`.
- Feast: `/Users/angsingh/feast-module-operator-pr66-tenant-rbac`, branch
  `fix/dch-tenant-scoped-rbac`, PR #66 rebased on the fetched upstream main.
- ODH: `/Users/angsingh/opendatahub-operator-migration-tenant-review`, upstream
  main containing merged #4356. No runtime ODH change is required for migration.

Changes are initially uncommitted. **`git archive HEAD` does not include them.**
Before builds, create an approved immutable source snapshot including new files,
record source/tree hashes, and make all dependent bundles match that snapshot.
Do not label an image with the base commit as though the base contains this work.

In Feast, regenerate the local bundle from the actual DCH candidate:

```sh
DCH_SOURCE_DIR=/Users/angsingh/data-connect-hub-migration-tenant-review make get-dch-manifests
make test verify-rbac lint
```

The local `-dirty` provenance marker is intentional until there is a published
immutable DCH revision. Do not submit it as the final #66 source pin. CI
force-fetches the pin independently, so hand-edited bundle changes cannot replace
a real source-pin update.

Required review: the bundled controller manager ClusterRole contains no direct
Secret permission, and the existing controller ClusterRoleBinding grants only
the remaining manager rules. Migration access appears only in runtime-created
namespace Roles and RoleBindings. Existing Feast/DR policies remain unchanged.

## 2. Local checks (no cluster access)

From DCH `dc-controller/`:

```sh
make manifests generate
make lint-fix
go build ./...
make test
helm lint charts
helm template migration-check charts > /path/to/private-evidence/dch-helm.yaml
kustomize build config/overlays/openshift > /path/to/private-evidence/dch-controller.yaml
```

The Makefile requests envtest Kubernetes 1.37. If downloading that version is
blocked, installed 1.36.2 can run the API-server authorization regression suite:

```sh
KUBEBUILDER_ASSETS="$(bin/setup-envtest use -i 1.36.2 -p path)" \
  go test $(go list ./... | grep -v /e2e) -count=1
```

Record the actual Kubernetes asset version used. Do not describe a 1.36 run as
the default 1.37 Makefile run. Use real envtest API authorization tests in
addition to fake-client tests. In particular, Role and Secret-access ClusterRole
bootstrap uses a **named apply request**, not collection POST: named `escalate`
cannot authorize a POST whose request attributes have no resource name.

Run Feast's unit/lint/RBAC checks and default/OpenShift rendering. Confirm the
rendered controller `CONTROLLER_SERVICE_ACCOUNT` equals the Deployment's actual
ServiceAccount name. Check an alternate Helm release name too; the current DCH
chart fixes its fullname in `_helpers.tpl` rather than exposing fullname overrides.

ODH: rerun the existing Data-handler/image-projection tests and delivery
validation on the final matching chart/image candidate. No new DSC field or
additional ODH Secret privilege should be necessary.

## 3. Required authorization and behavior matrix

| Case | Required result |
| --- | --- |
| Unlabelled B contains legacy Secret | No Secret request, import, annotation or migration grant in B |
| Label A after DCS exists | Controller automatically creates A's Role/binding and imports eligible Secrets |
| A labelled before startup/DCS | Eventually imports without removing/readding the label |
| Add a later Secret to A | Next periodic scan imports it; no Secret watch grant |
| Restart / existing synced annotation | No duplicate import; original Secret reference/credentials preserved |
| Missing type / unavailable REST / RBAC propagation | Automatic retry and recovery, without manual permission fixes |
| Managed Role/binding drift or deletion | Repaired; no adoption of administrator-owned objects |
| Migration SA access in A | Secret get/list/patch allowed; create/update/delete/watch denied |
| Migration SA access in untouched B | Secret get/list/patch denied |
| Cluster-wide requests | Secret list/watch denied for the controller identity |
| Named delegation | Bootstrap works for the two named runtime Roles; unrelated Secret-granting Roles in B are denied |
| Infrastructure | Selected DCS namespace has read-only controller access before database validation; wrong/duplicate DCS receives no grant |
| Types | Built-in aliases and custom tenant/configured-global types resolve correctly |
| Cleanup | Annotations cleared before migration permission removal; held resources keep acknowledgment pending; no credential deletion |
| User resources | Original UIDs/data hashes, user DCS/spec, user-created access resources and database persist |

Check controller authorization with the controller's actual identity, not an
administrator account. Check REST and Flight separately: REST's tenant binding
does not authorize the controller; migration does not automatically grant Flight
read access in ordinary tenants.

## 4. Cluster image/build preparation

Target API:
`https://api.dch-dsc-angad.lz8c.p3.openshiftapps.com:443`.

Prepared isolated run directory:
`~/Desktop/dch-validation/tenant-rbac-20261204T180830Z`.
Use its `private/kubeconfig` explicitly on **every** `oc`/`kubectl` command, check
the API and current authentication, and keep TLS verification enabled. Tokens
expire; do not print credentials or search other credential stores unprompted.

Build five images as the Desktop checklist describes: controller/REST/Flight
independently, then Feast containing the matching DCH bundle, then RHOAI containing
the matching Feast Data chart. Use new binary BuildConfigs and source archive
contexts, preserve recipe credential references, and verify immutable image
digests, source provenance and cluster architecture. Do not upload `.git`, raw
private evidence, credentials, or build outputs in a source context.

Preserve controller defaults: 192MiB GOMEMLIMIT, 128Mi request, 256Mi limit. Remove
inherited build-strategy `GOMEMLIMIT=3GiB` as specified by the manual checklist.
Use `BUILD_TYPE=LOCAL` and `USE_LOCAL=true` for the RHOAI local-chart candidate.
Freeze all five digests and chart/bundle hashes before changing the installation.

## 5. Supplied RHOAI catalog candidate

Inspect, do not assume compatibility from the tag/date:

```text
quay.io/rhoai/rhoai-fbc-fragment:rhoai-fbc-fragment-eg-2935@sha256:62eb1800304d335139fc32f5e08b12020e72a67323152f83b5e4778bf29426c8
```

Resolve the catalog's actual bundle and operator image digests. Inspect the
bundle's DSC v2/v3 DCH schema, related images and operator payload for merged
#4356's Data-module projection. Check the actual Feast chart/image and embedded
DCH bundle too: presence of #4356 does not mean this unmerged RBAC change exists.
Image labels alone are supporting provenance, not a complete feature test.

The image's `/configs` extraction previously timed out on a registry layer. No
catalog resources were installed. Save registry investigation separately from
live-cluster test evidence and retry using the immutable digest.

## 6. Approved live validation and handoff

Follow the Desktop checklist's manual phases, not its orchestration drafts:
build -> approved normal uninstall -> verify cleanup -> fresh install -> E2E.
Obtain exact destructive-scope approval before uninstalling. Keep owning
controllers running for finalizers; no forced product finalizers, admission/TLS
bypass, broad namespace/RBAC deletion, or silent repair.

Protect the build namespace, `dch-op-tenant-a`, PostgreSQL, eight existing fixtures,
unrelated operators and user RBAC. Inventory old RBAC by UID/owner/labels/subjects/
roleRef so stale broad grants cannot make tests falsely pass.

Install through DSC -> Feast -> dc-controller, not a manual migration-role
bootstrap. Verify controller-only DataReady before a user DCS/database exists,
then trusted external REST/Flight and SDK results, tenant denials, migration,
placement, DB-negative recovery, DCH Removed/re-enable, full normal cleanup and
current memory/readiness. Use the complete Desktop acceptance matrix.

Record PASS/FAIL/NOT RUN with timestamps and evidence paths; update the run's
handoff/checkpoint after each phase. Do not claim FIPS or S3/OCI/URI backend-query
coverage from migration records alone. Review results before updating PR #66.
