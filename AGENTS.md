# AGENTS.md

This file provides guidance to coding agents when
working with code in this repository.

## Requirements

- Rust stable 1.96+
- OpenSSL 3.2+ (required at build time by the `ossl` FIPS fork; the Makefile
  falls back to a conda/Homebrew prefix when the system OpenSSL is older)
- `cargo-audit` and `cargo-deny` (supply chain checks, used by `make audit`)
- Go 1.27.5+ (for dc-controller)
- Python 3.11+ (for SDK)
- PostgreSQL (for integration testing)
- Docker or Podman (for container builds)

## Quick Reference

```console
make build          # workspace build
make test           # all tests
make fmt            # format all crates
make lint           # clippy + fmt check
make doc            # rustdoc with -D warnings
make audit          # cargo audit + cargo deny check
make check-leaks    # scan git history for leaked secrets (gitleaks)
make check-sast     # semgrep SAST (new findings vs origin/main)
make check-fips     # FIPS crypto boundary (cargo deny per binary + clippy)
make container-all  # build all container images
make build-samples  # build the custom-connector sample
make lint-samples   # clippy + fmt check the custom-connector sample
make test-samples   # run the custom-connector sample unit tests
make container-sample # build the sample connector image from this checkout (CI)
```

Run a single test:

```console
cargo test -p commons --all-features -- test_name
cargo test -p postgres-connector -- test_name
cargo test -p sqlite-connector -- test_name
cargo test -p flight-service -- test_name
cargo test -p rest-service -- test_name
```

Python SDK:

```console
make sdk-test       # run SDK unit tests with coverage
make sdk-test-min   # run SDK unit tests on minimum dependency versions
make sdk-lint       # lint and format-check SDK
make sdk-fmt        # format SDK code
make sdk-typecheck  # run mypy on SDK
make sdk-all        # lint + typecheck + test
```

## Architecture

**Directory layout:**

```text
services/         binary crates (flight-service, rest-service)
connectors/       data source connectors (connectors/postgres, connectors/sqlite)
libs/             shared libraries (commons, pg-meta-store, kube-utils)
dc-controller/    Go-based ODH operator controller
sdk/python/       Python SDK (REST client)
config/           Kustomize deployment configs
hack/             scripts and tooling
docs/             project documentation
```

**Crate dependency flow:**

```text
services/flight (binary, gRPC :50051)
  -> libs/commons
  -> connectors/postgres -> libs/commons

services/rest (binary, HTTP :8080)
  -> libs/commons
  -> connectors/postgres -> libs/commons
```

- **libs/commons**: shared traits (`SQLReader`), types
  (`OutputStream`), and error definitions (`ConnectorError`)
- **connectors/postgres**: library that executes SQL
  queries against PostgreSQL via SQLx and streams
  results as Arrow `RecordBatch`es
- **services/flight**: Apache Arrow Flight gRPC server
  built with tonic; implements `FlightService` trait
  for columnar data transfer
- **services/rest**: HTTP API built with actix-web for
  connection metadata listing and data access

## Key Patterns

- **Streaming over buffering**: use `SQLReader::read`
  which returns a `Stream<Item = Result<RecordBatch>>`
  with configurable batch sizes. Do not collect full
  result sets into memory.
- **Arrow as the interchange format**: all tabular
  data flows through `arrow::record_batch::RecordBatch`.
  PostgreSQL types are mapped to Arrow types in
  `connectors/postgres/src/reader.rs`.
- **Trait-based data access**: data source connectors
  implement the `SQLReader<RecordBatch>` trait from
  commons. New connectors follow this pattern.

## Adding a Data Connector

1. Create a new crate under `connectors/`
2. Add it to `Cargo.toml` workspace members
3. Implement `SQLReader<RecordBatch>` from `commons::api`
4. Map source-specific types to Arrow `DataType`
5. Add unit tests for type mapping and streaming

## REST API Routes

- `GET /health` — health check

Connections (`/api/v1alpha1/data/connections`):

- `GET /api/v1alpha1/data/connections` — list connections
- `POST /api/v1alpha1/data/connections` — create connection
- `GET /api/v1alpha1/data/connections/{id}` — get connection
- `PATCH /api/v1alpha1/data/connections/{id}` — update connection
- `DELETE /api/v1alpha1/data/connections/{id}` — delete connection
- `GET /api/v1alpha1/data/connections/{id}/binary?path=<path>` — download binary data (S3, URI connectors)
- `POST /api/v1alpha1/data/connections/{id}/readiness` — audit an existing connection via flight service
- `PUT /api/v1alpha1/data/connections/{id}/exports/secrets/{secret_name}` — export connection credentials to a K8s secret

Connection types (`/api/v1alpha1/data/connection-types`):

- `GET /api/v1alpha1/data/connection-types` — list connection types
- `POST /api/v1alpha1/data/connection-types` — create connection type
- `GET /api/v1alpha1/data/connection-types/{id}` — get connection type
- `PATCH /api/v1alpha1/data/connection-types/{id}` — update connection type
- `DELETE /api/v1alpha1/data/connection-types/{id}` — delete connection type

Other:

- `POST /api/v1alpha1/data/test/credentials` — test credentials without persisting

Flight services (internal, `/api/v1alpha1/data/flights`):

- `POST /api/v1alpha1/data/flights` — register a flight service (discovers supported connectors, triggers connection-type audit)
- `PATCH /api/v1alpha1/data/flights/{id}` — update a flight service (JSON Merge Patch)
- `DELETE /api/v1alpha1/data/flights/{id}` — unregister a flight service

## Container Builds

Each service has its own `Containerfile` under
`services/` with multi-stage UBI9-minimal builds
and dependency caching. Build context is the
workspace root.

```console
make container-flight   # flight-service image
make container-rest     # rest-service image
make container-all      # both service images
```

The custom-connector sample deliberately ships **no** `Containerfile`
of its own. `services/flight/Containerfile` is the source of truth.
`make container-sample` derives a sample Containerfile from it and builds
the image from this checkout with locked path dependencies, so CI exercises
the DCH code under test. The user guide separately documents the standalone
builder flow with dependencies pinned to the matching DCH release. Containerfile
assertions make changes to the maintained flight Containerfile visible so the
recipe and user-guide instructions can be reviewed together.

The dc-controller has its own `Containerfile.konflux`
and is built from its own Makefile:

```console
cd dc-controller && make docker-build
```

## CI (GitHub Actions)

Workflows under `.github/workflows/`:

- **`build-and-test.yml`** — runs on every PR and push
  to `main`. Build, clippy, rustfmt check, unit tests,
  rustdoc warnings, and the custom-connector sample
  image build (`sample-container` job, replicates the
  PR source build). Uses
  `Swatinem/rust-cache` for dependency caching.
- **`supply-chain.yaml`** — runs on every PR and push to
  `main`.
  Two jobs: `security-audit` (`cargo audit`) and
  `dependency-check` (`cargo deny check` for advisories,
  licenses, bans, and sources). Ignored
  advisories that go stale fail via
  `unused-ignored-advisory = "deny"` in `deny.toml`.
- **`fips-source-check.yml`** — runs on every PR and push to `main`. Two jobs, both driven by the policy in `.github/fips/` (on PRs the base branch copy is used, so a policy change applies only after it merges on its own): `crypto-deps` runs `cargo deny` with `.github/fips/deny.toml` against the production graph of rest-service and flight-service (dev-dependencies excluded) to ban non-OpenSSL crypto crates and backend features; `crypto-lint` runs clippy with `.github/fips/clippy.toml` and only `disallowed_methods`/`disallowed_types` enabled, banning crypto entry points that bypass the OpenSSL-backed rustls provider. Sanctioned call sites use `#[allow(clippy::disallowed_methods, reason = "...")]` (not `#[expect]`, since `make lint` does not load that config) and must be listed in `.github/fips/lint-exemptions`. Run locally with `make check-fips`.
- **`api-contract.yml`** — runs on PRs to `main`. API contract checks from `red-hat-data-services/api-contract-tests` (enforce mode): breaking changes to `docs/api/openapi.yaml`, `dc-controller/charts/crds/*.yaml` or `dc-controller/config/crd/bases/*.yaml` relative to the baseline SHA fail the job, and the coverage job fails on any OpenAPI document or CRD not registered or excluded in `.rhoai/contracts.yaml`. Changing the baseline needs approval from someone other than the author.
- **`python-sdk.yml`** — runs on PRs touching `sdk/python/`.
  Lint, typecheck, and unit tests for the Python SDK.
- **`ci-dco-signoff.yml`** — runs on PRs. Verifies all
  commits have a `Signed-off-by:` trailer (DCO). Use
  `git commit -s` to sign off.
- **`ci-signed-commits.yml`** — runs on PRs. Verifies
  all commits have a valid GPG/SSH signature.
- **`ci-check-typos.yml`** — runs on PRs. Checks for
  common typos using `crate-ci/typos`.
- **`ci-secret-scanning.yml`** — runs on every PR and push
  to `main`. Scans the full git history for leaked secrets
  (API keys, tokens, passwords) with a pinned `gitleaks`,
  using the centrally synced `.gitleaks.toml` rules. Known
  false positives are baselined in `.gitleaksignore`; the
  workflow fails on any new finding. Run locally with
  `make check-leaks`.
- **`ci-semgrep.yml`** — runs on PRs to `main`. Static
  analysis with the centrally synced `semgrep.yaml` rules
  (Go, Python, YAML, generic secret patterns). Findings
  already on the PR base are baselined via
  `--baseline-commit`, so only findings introduced by the
  PR fail the job; the ~70 pre-existing findings on `main`
  (mostly test fixtures and manifest hardening items) are
  triaged separately. Suppress false positives inline with
  `# nosemgrep: <rule-id>` comments. Run locally with
  `make check-sast` (new findings vs `origin/main`, so commit
  your work first; `SEMGREP_BASELINE=` scans everything).
- **`ci-stale-reviews.yml`** — dismisses stale PR
  reviews after new pushes.

```console
make check-dco   # run DCO check locally
```

## ODH Integration Notes

- The ODH operator module manifests currently use **Kustomize v5** (following the MLflow operator pattern).
  The ODH team is actively migrating modules to **Helm v2 charts** (FeastOperator, OGX, Kserve, odh-observability
  all use Helm). We should plan to convert our `dc-controller/config/` overlays to a Helm chart in a future release.
  Reference PRs: opendatahub-operator#3813 (OGX/Helm), #3654 (MLflow/Kustomize migration).
- The DataConnectService CRD uses API group `dataconnecthub.opendatahub.io`.
- The DataConnectService application CR is namespaced. The platform-managed instance
  is `default-dataconnectservice` in `odh-dch-infra` (ODH) or
  `redhat-dch-infra` (RHOAI), with a DSC namespace override. The
  controller and Gateway HTTPRoute remain in the applications namespace.
- DSC onboarding uses `spec.components.data.dataConnectHub` and the existing
  Feast module operator / `Platform.spec.modules.data` boundary. Do not add an
  independent DCH module handler, Platform module entry, or DataConnectHub module
  CR. The Feast module installs dc-controller and manages its application CR;
  the platform aggregates module status into DSC. See
  `docs/dev-guide/dsc-data-onboarding-plan.md` for the implementation plan.
- Status follows the PlatformObject contract: `observedGeneration`, `distribution`, `releases`,
  and conditions `Ready`, `ProvisioningSucceeded`, `Degraded`.
- Application images are resolved from env vars for disconnected/air-gapped support:
  `RELATED_IMAGE_ODH_DATA_CONNECT_HUB_REST_IMAGE` (rest-service) and
  `RELATED_IMAGE_ODH_DATA_CONNECT_HUB_FLIGHT_IMAGE` (flight-service).
