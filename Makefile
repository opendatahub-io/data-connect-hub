# -------------------------------------------------------------------
# Configuration
# -------------------------------------------------------------------

VERSION          ?= $(shell perl -ne 'if (/^version\s*=\s*"(.+)"/) { print $$1; exit }' Cargo.toml */Cargo.toml 2>/dev/null)
ifeq ($(strip $(VERSION)),)
$(error VERSION could not be determined; set VERSION explicitly)
endif
IMAGE            ?= data-connection-hub
CONTAINER_ENGINE ?= $(shell command -v podman 2>/dev/null || command -v docker 2>/dev/null)
REDOCLY_CLI      ?= docker.io/redocly/cli:2.69.0
V                ?=

# The ossl crate (the dch-fips fork behind rustls-ossl) needs OpenSSL >= 3.2
# at build time and finds it through pkg-config. Ubuntu 24.04 ships 3.0, so
# when the system OpenSSL is too old, fall back to prefixes that carry a
# newer one (conda, Homebrew). Setting PKG_CONFIG_PATH yourself bypasses
# this entirely: the first probe below then succeeds and nothing is prepended.
OPENSSL_PREFIXES := $(CONDA_PREFIX) $(HOME)/miniforge3 $(HOME)/miniconda3 \
                    $(HOME)/anaconda3 /home/linuxbrew/.linuxbrew /opt/homebrew

ifeq ($(shell pkg-config --atleast-version=3.2 openssl 2>/dev/null && echo yes),)
  _OPENSSL_PREFIX := $(shell for p in $(OPENSSL_PREFIXES); do \
      if [ -n "$$p" ] && [ -f "$$p/lib/pkgconfig/openssl.pc" ] && \
         PKG_CONFIG_PATH="$$p/lib/pkgconfig" pkg-config --atleast-version=3.2 openssl; then \
        printf '%s' "$$p"; break; \
      fi; \
    done)
  ifneq ($(_OPENSSL_PREFIX),)
    export PKG_CONFIG_PATH := $(_OPENSSL_PREFIX)/lib/pkgconfig$(if $(PKG_CONFIG_PATH),:$(PKG_CONFIG_PATH))
    export LD_LIBRARY_PATH := $(_OPENSSL_PREFIX)/lib$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
  else
    $(warning system OpenSSL < 3.2 and no newer one found in $(OPENSSL_PREFIXES); the ossl build will fail. Install OpenSSL >= 3.2 (e.g. conda install openssl) or export PKG_CONFIG_PATH to a prefix that has it.)
  endif
endif

ifneq ($(V),)
  _NOCAPTURE := -- --nocapture
endif

.PHONY: all build release check clean \
	test test-unit test-integration \
	check-elasticsearch-fips \
	test-fips-negative-rest \
	test-fips-negative-rest-container \
	test-fips-negative-flight \
	test-fips-negative-flight-container \
	test-fips-policy-rest \
	test-fips-policy-flight \
	test-fips-policy-rest-container \
	test-fips-policy-flight-container \
	test-fips-host \
	verify-fips-cluster \
	lint fmt doc audit check-dco check-leaks check-sast \
	check-fips check-fips-deps check-fips-lint \
	require-container-engine \
	container-flight container-rest container-all \
	container-run-flight container-run-rest \
	oc-setup-flight oc-setup-rest oc-setup-all \
	oc-build-flight oc-build-rest oc-build-all \
	sdk-install sdk-test sdk-test-min sdk-lint sdk-fmt sdk-typecheck sdk-build sdk-package-check sdk-all \
	e2e-venv e2e-lint e2e-fmt build-samples lint-samples test-samples container-sample \
	setup-hooks help

# -------------------------------------------------------------------
# All
# -------------------------------------------------------------------

all: build fmt lint test audit

# -------------------------------------------------------------------
# Build
# -------------------------------------------------------------------

build:
	cargo build --workspace

release:
	cargo build --workspace --release

check:
	cargo check --workspace

clean:
	cargo clean

# -------------------------------------------------------------------
# Container
# -------------------------------------------------------------------

require-container-engine:
ifndef CONTAINER_ENGINE
	$(error No container engine found — install podman or docker)
endif

container-flight: | require-container-engine
	"$(CONTAINER_ENGINE)" build -t "$(IMAGE)-flight:$(VERSION)" -f services/flight/Containerfile .

container-rest: | require-container-engine
	"$(CONTAINER_ENGINE)" build -t "$(IMAGE)-rest:$(VERSION)" -f services/rest/Containerfile .

container-all: container-flight container-rest

container-run-flight: | require-container-engine
	"$(CONTAINER_ENGINE)" run --rm --network=host \
		-v "$(CURDIR)/.local/flight-config.toml:/config/config.toml:ro" \
		"$(IMAGE)-flight:$(VERSION)" 2>&1

container-run-rest: | require-container-engine
	"$(CONTAINER_ENGINE)" run --rm --network=host \
		-v "$(CURDIR)/.local/rest-config.toml:/config/config.toml:ro" \
		"$(IMAGE)-rest:$(VERSION)" 2>&1

# -------------------------------------------------------------------
# OpenShift Builds
# -------------------------------------------------------------------

OC_NAMESPACE          ?= default
OC_EXCLUDE_SERVICES   ?= (^|/)(\.git|target|dc-controller|docs|\.local|\.claude|\.github)(/|$$)
OC_EXCLUDE_CONTROLLER ?= (^|/)(\.git|target|libs|connectors|services|docs|\.local|\.claude|\.github)(/|$$)
export OC_NAMESPACE OC_EXCLUDE_SERVICES OC_EXCLUDE_CONTROLLER

oc-setup-flight:
	oc apply -k .local/openshift-build/flight-service -n "$${OC_NAMESPACE}"

oc-setup-rest:
	oc apply -k .local/openshift-build/rest-service -n "$${OC_NAMESPACE}"

oc-setup-all: oc-setup-flight oc-setup-rest

oc-build-flight:
	oc start-build flight-service-ubi9 --from-dir=. --follow -n "$${OC_NAMESPACE}" \
		--exclude="$${OC_EXCLUDE_SERVICES}"

oc-build-rest:
	oc start-build rest-service-ubi9 --from-dir=. --follow -n "$${OC_NAMESPACE}" \
		--exclude="$${OC_EXCLUDE_SERVICES}"

oc-build-all: oc-build-flight oc-build-rest

# -------------------------------------------------------------------
# Test
# -------------------------------------------------------------------

test:
	cargo test --workspace $(_NOCAPTURE)

test-unit:
	cargo test -p commons --all-features $(_NOCAPTURE)
	cargo test -p postgres-connector $(_NOCAPTURE)
	cargo test -p sqlite-connector $(_NOCAPTURE)
	cargo test -p elasticsearch-connector $(_NOCAPTURE)
	cargo test -p milvus-connector $(_NOCAPTURE)
	cargo test -p s3-connector $(_NOCAPTURE)
	cargo test -p uri-connector $(_NOCAPTURE)
	cargo test -p kube-utils $(_NOCAPTURE)
	cargo test -p pg-meta-store $(_NOCAPTURE)
	cargo test -p rest-service $(_NOCAPTURE)

test-integration:
	cargo test -p flight-service $(_NOCAPTURE)

check-elasticsearch-fips:
	cargo check -p flight-service --no-default-features --features elasticsearch
	cargo test -p elasticsearch-connector $(_NOCAPTURE)
	if cargo tree -p elasticsearch-connector -e no-dev | grep -Eq '^(ring|aws-lc-rs) v'; then \
		echo "elasticsearch-connector production dependency graph contains ring or aws-lc-rs" >&2; exit 1; \
	fi

# Runs the release binary in a fresh process with only OpenSSL's auxiliary
# `base` provider loaded. FIPS enforcement is disabled for this test: startup
# must still fail, proving the service cannot fall back to non-OpenSSL crypto.
test-fips-negative-rest:
	cargo build -p rest-service --release
	./hack/test-fips-negative-rest.sh

test-fips-negative-rest-container: container-rest | require-container-engine
	./hack/test-fips-negative-rest-container.sh \
		"$(CONTAINER_ENGINE)" \
		"$(IMAGE)-rest:$(VERSION)"

test-fips-negative-flight:
	cargo build -p flight-service --release
	./hack/test-fips-negative-flight.sh

test-fips-negative-flight-container: container-flight | require-container-engine
	./hack/test-fips-negative-flight-container.sh \
		"$(CONTAINER_ENGINE)" \
		"$(IMAGE)-flight:$(VERSION)"

test-fips-policy-rest:
	cargo build -p rest-service --release
	./hack/test-fips-policy-rest.sh

test-fips-policy-flight:
	cargo build -p flight-service --release
	./hack/test-fips-policy-flight.sh

test-fips-policy-rest-container: container-rest | require-container-engine
	./hack/test-fips-policy-container.sh \
		"$(CONTAINER_ENGINE)" \
		"$(IMAGE)-rest:$(VERSION)" \
		rest

test-fips-policy-flight-container: container-flight | require-container-engine
	./hack/test-fips-policy-container.sh \
		"$(CONTAINER_ENGINE)" \
		"$(IMAGE)-flight:$(VERSION)" \
		flight

test-fips-host:
	cargo build -p rest-service -p flight-service --release
	./hack/test-fips-negative-rest.sh
	./hack/test-fips-negative-flight.sh
	./hack/test-fips-policy-rest.sh
	./hack/test-fips-policy-flight.sh

verify-fips-cluster:
	env \
		FLIGHT_POD_SELECTOR="$${FLIGHT_POD_SELECTOR:-app.kubernetes.io/name=flight-service}" \
		FLIGHT_GRPC_PORT="$${FLIGHT_GRPC_PORT:-8443}" \
		FLIGHT_TLS="$${FLIGHT_TLS:-true}" \
		./hack/verify-fips-cluster.sh \
			"$${OC_NAMESPACE:?OC_NAMESPACE must be set}" \
			"$${REST_DEPLOYMENT:-rest-service}" \
			"$${REST_CONTAINER:-rest-server}" \
			"$${FLIGHT_DEPLOYMENT:-flight-service}" \
			"$${FLIGHT_CONTAINER:-flight-server}" \
			"$${FIPS_TENANT_ID:-$${OC_NAMESPACE}}"

# Live S3 tests. Brings up a local SeaweedFS that enforces SigV4, since the
# unit stubs do not verify signatures and so cannot catch a bad one.
test-s3-live:
	hack/run-s3-test-backend.sh up
	hack/run-s3-test-backend.sh run \
		cargo test -p s3-connector --test live_s3_test -- --ignored $(_NOCAPTURE)

test-s3-live-down:
	hack/run-s3-test-backend.sh down

# -------------------------------------------------------------------
# Quality
# -------------------------------------------------------------------

lint:
	cargo clippy --workspace --all-targets -- -D warnings
	cargo fmt --all -- --check

fmt:
	cargo fmt --all

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items

audit:
	cargo audit
	cargo deny check
	# The sample is a standalone workspace with its own lock; advisories are
	# not re-checked because its graph is a subset of the root workspace's
	# (scanned above) and the shared ignore list would trip
	# unused-ignored-advisory. bans+sources enforce the FIPS crypto-crate
	# boundary and the git-source allowlist for it.
	cargo deny --manifest-path samples/custom-connector/Cargo.toml check bans licenses sources

check-dco:
	@bash hack/check-dco.sh

# Pinned gitleaks for check-leaks, downloaded on demand into the gitignored
# .local/bin. Keep the version in sync with
# .github/workflows/ci-secret-scanning.yml.
GITLEAKS_VERSION ?= 8.28.0
GITLEAKS_DIR     := .local/bin
GITLEAKS_OS      := $(shell uname -s | tr '[:upper:]' '[:lower:]')
GITLEAKS_ARCH    := $(shell uname -m | sed -e 's/^x86_64$$/x64/' -e 's/^aarch64$$/arm64/')
GITLEAKS_ASSET   := gitleaks_$(GITLEAKS_VERSION)_$(GITLEAKS_OS)_$(GITLEAKS_ARCH).tar.gz
GITLEAKS_LOCAL   := $(GITLEAKS_DIR)/gitleaks-$(GITLEAKS_VERSION)

$(GITLEAKS_DIR):
	mkdir -p $@

# Downloaded from the official release and verified against its checksums
# file so check-leaks always runs the exact version CI uses.
$(GITLEAKS_LOCAL): | $(GITLEAKS_DIR)
	tmp=$$(mktemp -d) && \
	curl -sSLfo "$$tmp/$(GITLEAKS_ASSET)" \
		"https://github.com/gitleaks/gitleaks/releases/download/v$(GITLEAKS_VERSION)/$(GITLEAKS_ASSET)" && \
	curl -sSLfo "$$tmp/checksums.txt" \
		"https://github.com/gitleaks/gitleaks/releases/download/v$(GITLEAKS_VERSION)/gitleaks_$(GITLEAKS_VERSION)_checksums.txt" && \
	grep -F "$(GITLEAKS_ASSET)" "$$tmp/checksums.txt" | (cd "$$tmp" && { sha256sum --check - || shasum -a 256 --check -; }) && \
	tar -xzf "$$tmp/$(GITLEAKS_ASSET)" -C "$(GITLEAKS_DIR)" gitleaks && \
	mv "$(GITLEAKS_DIR)/gitleaks" "$@" && \
	rm -rf "$$tmp"

check-leaks: $(GITLEAKS_LOCAL)
	"$(GITLEAKS_LOCAL)" git --verbose --redact --no-banner .

# Pinned semgrep for check-sast, installed on demand into the gitignored
# .local/semgrep-venv. Keep the version in sync with
# .github/workflows/ci-semgrep.yml.
SEMGREP_VERSION ?= 1.187.0
SEMGREP_VENV    := .local/semgrep-venv
# Findings already on the baseline commit do not fail the scan; only new
# ones do. Set SEMGREP_BASELINE= (empty) to report every finding.
SEMGREP_BASELINE ?= origin/main

ifeq ($(strip $(SEMGREP_BASELINE)),)
  SEMGREP_BASELINE_ARGS :=
else
  SEMGREP_BASELINE_ARGS := --baseline-commit "$(SEMGREP_BASELINE)"
endif

$(SEMGREP_VENV)/bin/python3:
	python3 -m venv $(SEMGREP_VENV)

check-sast: | $(SEMGREP_VENV)/bin/python3
	$(SEMGREP_VENV)/bin/pip install --quiet "semgrep==$(SEMGREP_VERSION)"
	$(SEMGREP_VENV)/bin/semgrep scan --config semgrep.yaml $(SEMGREP_BASELINE_ARGS) \
		--severity ERROR --severity WARNING --error --metrics=off .

# FIPS crypto boundary: the policy in $(FIPS_POLICY_DIR) bans non-OpenSSL
# crypto crates and features from each shipped binary's production graph, and
# crypto entry points that bypass the OpenSSL-backed rustls provider.
FIPS_POLICY_DIR  ?= $(CURDIR)/.github/fips
FIPS_BINARIES    := services/rest services/flight

check-fips: check-fips-deps check-fips-lint

check-fips-deps:
	@set -e; for bin in $(FIPS_BINARIES); do \
		echo "cargo deny: $$bin"; \
		cargo deny --manifest-path $$bin/Cargo.toml --exclude-dev \
			--config $(FIPS_POLICY_DIR)/deny.toml check bans; \
	done

check-fips-lint:
	./hack/check-fips-lint-exemptions.sh $(FIPS_POLICY_DIR)/lint-exemptions
	CLIPPY_CONF_DIR=$(FIPS_POLICY_DIR) cargo clippy --workspace --all-targets -- \
		-A clippy::all -D clippy::disallowed_methods -D clippy::disallowed_types

# -------------------------------------------------------------------
# Samples
# -------------------------------------------------------------------

SAMPLES_DIR := samples/custom-connector
SAMPLE_BUILD_DIR := .local/sample-connector-build

build-samples:
	cargo build --manifest-path $(SAMPLES_DIR)/Cargo.toml

lint-samples:
	cargo clippy --manifest-path $(SAMPLES_DIR)/Cargo.toml --all-targets -- -D warnings
	cargo fmt --manifest-path $(SAMPLES_DIR)/Cargo.toml -- --check

test-samples:
	cargo test --manifest-path $(SAMPLES_DIR)/Cargo.toml $(_NOCAPTURE)

# Replicates the user-guide flow: copy the skeleton out of the repo, point
# the DCH dependencies at git, rename the crate, derive the Containerfile
# from services/flight/Containerfile (the maintained source of truth), and
# build the image from the copied crate root. Each Containerfile edit is a
# separate sed followed by an assertion, so CI fails loudly if
# services/flight/Containerfile changes shape. Keep the sed replacements
# in sync with docs/user-guide/custom-connector.md.
container-sample: | require-container-engine
	rm -rf "$(SAMPLE_BUILD_DIR)"
	mkdir -p "$(SAMPLE_BUILD_DIR)"
	cp -r $(SAMPLES_DIR)/. "$(SAMPLE_BUILD_DIR)"
	rm -rf "$(SAMPLE_BUILD_DIR)/target"
	cp rust-toolchain.toml services/flight/Containerfile "$(SAMPLE_BUILD_DIR)"
	mkdir -p "$(SAMPLE_BUILD_DIR)/config/openssl"
	cp config/openssl/fips.cnf "$(SAMPLE_BUILD_DIR)/config/openssl/"
	sed -i \
		-e 's|name = "custom-connector"|name = "sample-flight-service"|' \
		-e 's|{ path = "../../libs/commons" }|{ git = "https://github.com/opendatahub-io/data-connect-hub.git" }|' \
		-e 's|{ path = "../../services/flight", default-features = false }|{ git = "https://github.com/opendatahub-io/data-connect-hub.git", default-features = false }|' \
		-e 's|{ path = "../../libs/fips-utils" }|{ git = "https://github.com/opendatahub-io/data-connect-hub.git" }|' \
		-e 's|{ path = "../../libs/kube-utils" }|{ git = "https://github.com/opendatahub-io/data-connect-hub.git" }|' \
		-e 's|{ path = "../../libs/pg-meta-store" }|{ git = "https://github.com/opendatahub-io/data-connect-hub.git" }|' \
		"$(SAMPLE_BUILD_DIR)/Cargo.toml"
	
	sed -i 's|^COPY libs/ ./libs/$$|COPY src/ ./src/|' "$(SAMPLE_BUILD_DIR)/Containerfile"
	grep -q '^COPY src/ ./src/$$' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: COPY libs/ was not rewritten to COPY src/ — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	sed -i '/^COPY connectors\//d' "$(SAMPLE_BUILD_DIR)/Containerfile"
	! grep -q '^COPY connectors/' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: COPY connectors/ line was not deleted — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	sed -i '/^COPY services\//d' "$(SAMPLE_BUILD_DIR)/Containerfile"
	! grep -q '^COPY services/' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: COPY services/ line was not deleted — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	sed -i 's|cargo build --release -p flight-service|cargo build --release|' "$(SAMPLE_BUILD_DIR)/Containerfile"
	! grep -q -- '-p flight-service' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: cargo build -p flight-service was not rewritten — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	sed -i 's|flight-service|sample-flight-service|g' "$(SAMPLE_BUILD_DIR)/Containerfile"
	! grep -qE '(^|[^-])flight-service' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: flight-service binary was not renamed everywhere — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	grep -q '^ENTRYPOINT \["sample-flight-service"\]$$' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: ENTRYPOINT does not reference the renamed binary — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	
	sed -i 's|Flight Service (gRPC/Arrow Flight)|custom connector Flight service|' "$(SAMPLE_BUILD_DIR)/Containerfile"
	grep -q 'custom connector Flight service' "$(SAMPLE_BUILD_DIR)/Containerfile" || \
		{ echo "ERROR: LABEL description was not rewritten — services/flight/Containerfile changed; update this recipe and docs/user-guide/custom-connector.md"; exit 1; }
	"$(CONTAINER_ENGINE)" build -t "$(IMAGE)-sample-connector:$(VERSION)" -f "$(SAMPLE_BUILD_DIR)/Containerfile" "$(SAMPLE_BUILD_DIR)"

# -------------------------------------------------------------------
# Python SDK
# -------------------------------------------------------------------

PYTHON_SDK_DIR := sdk/python

ifdef VIRTUAL_ENV
  SDK_PYTHON       := python3
  SDK_BIN          :=
  SDK_VENV_PREREQ  :=
else
  SDK_PYTHON       := $(PYTHON_SDK_DIR)/.venv/bin/python3
  SDK_BIN          := .venv/bin/
  SDK_VENV_PREREQ  := $(SDK_PYTHON)
endif

$(PYTHON_SDK_DIR)/.venv/bin/python3:
	python3 -m venv $(PYTHON_SDK_DIR)/.venv

sdk-venv: $(SDK_VENV_PREREQ)

sdk-install: sdk-venv
	$(SDK_PYTHON) -m pip install --upgrade -r "$(PYTHON_SDK_DIR)/requirements.txt"
	$(SDK_PYTHON) -m pip install -e "$(PYTHON_SDK_DIR)[flight,dev]"

sdk-test: sdk-venv
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)pytest tests/ -v --cov=data_connect_hub --cov-report=term-missing --cov-report=html:htmlcov

# Separate venv so the pinned minimum versions never downgrade the dev venv.
# Uses the oldest supported Python: the pinned pyarrow/pandas have no wheels for
# newer ones. Override on the command line, e.g.
# make sdk-test-min SDK_MIN_PYTHON="$(uv python find 3.11)"
SDK_MIN_VENV   := $(PYTHON_SDK_DIR)/.venv-min
SDK_MIN_PYTHON ?= python3.11

$(SDK_MIN_VENV)/bin/python3:
	"$(SDK_MIN_PYTHON)" -m venv "$(SDK_MIN_VENV)"

sdk-test-min: $(SDK_MIN_VENV)/bin/python3
	$(SDK_MIN_VENV)/bin/python3 -m pip install --upgrade -r "$(PYTHON_SDK_DIR)/requirements.txt"
	$(SDK_MIN_VENV)/bin/python3 -m pip install -e "$(PYTHON_SDK_DIR)[flight,dev]" -c "$(PYTHON_SDK_DIR)/constraints-min.txt"
	cd $(PYTHON_SDK_DIR) && "$(abspath $(SDK_MIN_VENV))/bin/pytest" tests/ -v

sdk-lint: sdk-venv
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)ruff check src/ tests/ examples/*.py
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)ruff format --check src/ tests/ examples/*.py

sdk-fmt: sdk-venv
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)ruff format src/ tests/ examples/*.py
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)ruff check --fix src/ tests/ examples/*.py

sdk-typecheck: sdk-venv
	cd $(PYTHON_SDK_DIR) && $(SDK_BIN)mypy src/

sdk-build: sdk-venv
	rm -rf "$(PYTHON_SDK_DIR)/dist"
	"$(SDK_PYTHON)" -m build --outdir "$(PYTHON_SDK_DIR)/dist" "$(PYTHON_SDK_DIR)"

sdk-package-check: sdk-build
	"$(SDK_PYTHON)" -m twine check "$(PYTHON_SDK_DIR)"/dist/*

sdk-all: sdk-lint sdk-typecheck sdk-test sdk-package-check

# -------------------------------------------------------------------
# E2E
# -------------------------------------------------------------------

E2E_DIR := e2e

ifdef VIRTUAL_ENV
  E2E_PYTHON      := python3
  E2E_BIN         :=
  E2E_VENV_PREREQ :=
else
  E2E_PYTHON      := $(E2E_DIR)/.venv/bin/python3
  E2E_BIN         := .venv/bin/
  E2E_VENV_PREREQ := $(E2E_PYTHON)
endif

$(E2E_DIR)/.venv/bin/python3:
	python3 -m venv $(E2E_DIR)/.venv

e2e-venv: $(E2E_VENV_PREREQ)

e2e-lint: e2e-venv
	$(E2E_PYTHON) -m pip install --quiet "ruff>=0.5"
	cd $(E2E_DIR) && $(E2E_BIN)ruff check tests/ scenarios/ conftest.py
	cd $(E2E_DIR) && $(E2E_BIN)ruff format --check tests/ scenarios/ conftest.py

e2e-fmt: e2e-venv
	$(E2E_PYTHON) -m pip install --quiet "ruff>=0.5"
	cd $(E2E_DIR) && $(E2E_BIN)ruff format tests/ scenarios/ conftest.py
	cd $(E2E_DIR) && $(E2E_BIN)ruff check --fix tests/ scenarios/ conftest.py

# -------------------------------------------------------------------
# OpenAPI docs
# -------------------------------------------------------------------

generate-openapi-docs:
	@if command -v redocly >/dev/null 2>&1; then \
		$(MAKE) _generate-openapi-docs-native; \
	elif [ -n "$(CONTAINER_ENGINE)" ]; then \
		$(MAKE) _generate-openapi-docs-container; \
	else \
		echo "redocly not found and container runtime not available."; \
		exit 1; \
	fi

_generate-openapi-docs-native:
	@echo "1. Bundling external spec to openapi.yaml (with x-internal removed)..."
	redocly bundle external@latest --output docs/api/openapi.yaml --remove-unused-components
	@echo "2. Bundling external spec to openapi.json (with x-internal removed)..."
	redocly bundle external@latest --ext json --output docs/api/openapi.json
	@echo "3. Bundling internal spec to openapi-internal.yaml..."
	redocly bundle internal@latest --output docs/api/openapi-internal.yaml --remove-unused-components
	@echo "4. Bundling internal spec to openapi-internal.json..."
	redocly bundle internal@latest --ext json --output docs/api/openapi-internal.json
	@echo "5. Building public HTML from external spec..."
	redocly build-docs docs/api/openapi.json --output=docs/api/index-public.html
	@echo "6. Building private HTML from internal spec..."
	redocly build-docs docs/api/openapi-internal.json --output=docs/api/index-private.html
	@echo "7. Copying public HTML to index.html..."
	cp docs/api/index-public.html docs/api/index.html

_generate-openapi-docs-container:
	@echo "Generating OpenAPI docs using $(CONTAINER_ENGINE)..."
	"$(CONTAINER_ENGINE)" run --rm \
		--pull=newer \
		-v "$$PWD:/spec:Z" \
		--entrypoint sh \
		$(REDOCLY_CLI) -c ' \
			echo "1. Bundling external spec to openapi.yaml (with x-internal removed)..." && redocly bundle external@latest --output docs/api/openapi.yaml --remove-unused-components && \
			echo "2. Bundling external spec to openapi.json (with x-internal removed)..." && redocly bundle external@latest --ext json --output docs/api/openapi.json && \
			echo "3. Bundling internal spec to openapi-internal.yaml (with x-internal removed)..." && redocly bundle internal@latest --output docs/api/openapi-internal.yaml --remove-unused-components && \
			echo "4. Bundling internal spec to openapi-internal.json (with x-internal removed)..." && redocly bundle internal@latest --ext json --output docs/api/openapi-internal.json && \
			echo "5. Building public HTML from external spec..." && redocly build-docs docs/api/openapi.json --output=docs/api/index-public.html && \
			echo "6. Building private HTML from internal spec..." && redocly build-docs docs/api/openapi-internal.json --output=docs/api/index-private.html && \
			echo "7. Copying public HTML to index.html..." && cp docs/api/index-public.html docs/api/index.html \
		'

# -------------------------------------------------------------------
# Dev Setup
# -------------------------------------------------------------------

setup-hooks:
	@command -v pre-commit >/dev/null 2>&1 || { \
		echo "pre-commit not found. Install it first (for example: pipx install pre-commit)."; \
		exit 1; \
	}
	pre-commit install
	@echo "Pre-commit hook installed."

# -------------------------------------------------------------------
# Help
# -------------------------------------------------------------------

help:
	@echo "Variables:"
	@echo "  V=1                  show test output (--nocapture)"
	@echo "  SEMGREP_BASELINE     base commit for check-sast (default origin/main; empty = scan all)"
	@echo ""
	@echo "Top-level:"
	@echo "  all                  build + fmt + lint + test + audit"
	@echo ""
	@echo "Build:"
	@echo "  build                cargo build --workspace"
	@echo "  release              cargo build --workspace --release"
	@echo "  check                cargo check --workspace"
	@echo "  clean                cargo clean"
	@echo ""
	@echo "Test:"
	@echo "  test                 run all tests"
	@echo "  test-unit            unit tests (commons, connectors, kube-utils, pg-meta-store, rest-service)"
	@echo "  test-integration     integration tests (flight-service)"
	@echo ""
	@echo "Quality:"
	@echo "  test-s3-live         s3-connector tests against a local S3 backend"
	@echo "  test-s3-live-down    remove the local S3 test backend"
	@echo "  lint                 clippy + rustfmt check"
	@echo "  fmt                  format all crates"
	@echo "  doc                  rustdoc with warnings"
	@echo "  audit                cargo audit + cargo deny check"
	@echo "  check-dco            verify Signed-off-by trailers"
	@echo "  check-leaks          scan git history for leaked secrets (pinned gitleaks, auto-downloaded)"
	@echo "  check-sast           semgrep static analysis (new findings vs origin/main)"
	@echo "  check-fips           check-fips-deps + check-fips-lint"
	@echo "  check-fips-deps      cargo deny: no non-OpenSSL crypto in shipped binaries"
	@echo "  check-fips-lint      clippy: no crypto entry points bypassing rustls-ossl"
	@echo ""
	@echo "Container:"
	@echo "  container-flight     build flight-service image"
	@echo "  container-rest       build rest-service image"
	@echo "  container-all        build all service images"
	@echo "  container-run-flight run flight-service container (host network)"
	@echo "  container-run-rest   run rest-service container (host network)"
	@echo ""
	@echo "OpenShift Builds (OC_NAMESPACE=default):"
	@echo "  oc-setup-flight      apply flight-service BuildConfig overlay"
	@echo "  oc-setup-rest        apply rest-service BuildConfig overlay"
	@echo "  oc-setup-all         apply all BuildConfig overlays"
	@echo "  oc-build-flight      start flight-service build on cluster"
	@echo "  oc-build-rest        start rest-service build on cluster"
	@echo "  oc-build-all         build all services on cluster"
	@echo ""
	@echo "Samples:"
	@echo "  build-samples       build the custom-connector sample"
	@echo "  lint-samples        clippy + rustfmt check the custom-connector sample"
	@echo "  test-samples        run the custom-connector sample unit tests"
	@echo "  container-sample    build the custom-connector sample image (user-guide flow)"
	@echo ""
	@echo "Python SDK:"
	@echo "  sdk-install          install SDK in editable mode with dev deps"
	@echo "  sdk-test             run SDK unit tests with coverage"
	@echo "  sdk-test-min         run SDK unit tests on minimum dependency versions"
	@echo "  sdk-lint             lint and format-check SDK"
	@echo "  sdk-fmt              format SDK code"
	@echo "  sdk-typecheck        run mypy on SDK"
	@echo "  sdk-build            build SDK wheel and source distribution"
	@echo "  sdk-package-check    build and validate SDK distribution metadata"
	@echo "  sdk-all              lint + typecheck + test + package check SDK"
	@echo ""
	@echo "E2E:"
	@echo "  e2e-lint             lint and format-check E2E tests"
	@echo "  e2e-fmt              format and auto-fix E2E tests"
