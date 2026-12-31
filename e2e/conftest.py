"""E2E test fixtures for Data Connect Hub.

Configuration is read from environment variables, typically written
by run-e2e.sh into .env and loaded at the top of this file.

    DCH_GATEWAY_ENDPOINT   Gateway host or host:port (REST + Flight)
    DCH_TENANT_ID          Tenant namespace
    DCH_NEIGHBOR_TENANT_ID Second tenant namespace the e2e user can also access (tenancy tests)
    DCH_AUTH_TOKEN          Bearer token
    DCH_GATEWAY_AUTH_REQUIRED  Authenticate health checks at the platform Gateway
    DCH_INSECURE           Skip TLS verify           (default: false)
    DCH_CA_CERT            CA cert path              (optional)
    DCH_PG_SECRET          K8s secret name for PG    (set by run-e2e.sh, enables query tests)
    DCH_TENANT_PG_URL          Raw PostgreSQL URI used by inline-credential tests
    DCH_TENANT_PG_CA_CERT      PostgreSQL CA certificate path
    DCH_TENANT_PG_CLIENT_CERT  PostgreSQL client certificate path
    DCH_TENANT_PG_CLIENT_KEY   PostgreSQL client key path
    DCH_GLOBAL_NAMESPACE   Namespace the global namespace tests label as global
                           (set by run-e2e.sh when the platform Auth CR exists)
    DCH_SAMPLE_CONNECTOR_ENABLED  Enable sample custom connector tests
                                  (set by hack/ci when the sample connector is deployed)
    DCH_SAMPLE_TYPE_NAME   Sample connection type name    (default: sample)
    DCH_SAMPLE_PROVIDER    Sample connector provider      (default: sample)
    DCH_SAMPLE_SECRET      K8s secret name for the sample connection (set by run-e2e.sh)
    DCH_DCS_CR_NAME        DataConnectService CR name     (default: default-dcs)
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TypeVar

import httpx
import pytest

from data_connect_hub import (
    ConnectionType,
    CredentialField,
    CredentialsRef,
    DataConnectClient,
    DataConnection,
    DCHConnectionError,
    InlineCredentials,
)
from data_connect_hub.client import _build_urls

_T = TypeVar("_T")

# ---------------------------------------------------------------------------
# Load .env written by run-e2e.sh (does not override existing env vars)
# ---------------------------------------------------------------------------

_ENV_FILE = Path(__file__).parent / ".env"
if _ENV_FILE.exists():
    for line in _ENV_FILE.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key, value)


# ---------------------------------------------------------------------------
# Config fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def gateway_endpoint() -> str:
    return os.environ.get("DCH_GATEWAY_ENDPOINT", "https://localhost:8443")


@pytest.fixture(scope="session")
def rest_url(gateway_endpoint: str) -> str:
    """REST base URL the SDK derives from *gateway_endpoint*.

    Only for the raw ``httpx`` fixture below, so it targets the exact URL the
    SDK targets; SDK-based tests should take ``gateway_endpoint`` directly.
    """
    rest, _ = _build_urls(gateway_endpoint)
    return rest


@pytest.fixture(scope="session")
def flight_metrics_url() -> str | None:
    return os.environ.get("DCH_FLIGHT_METRICS_URL") or None


@pytest.fixture(scope="session")
def rest_metrics_url() -> str | None:
    return os.environ.get("DCH_REST_METRICS_URL") or None


@pytest.fixture(scope="session")
def jaeger_query_url() -> str | None:
    return os.environ.get("DCH_JAEGER_QUERY_URL") or None


@pytest.fixture(scope="session")
def audit_enabled() -> bool:
    return os.environ.get("DCH_AUDIT_ENABLED", "true").lower() in ("true", "1", "yes")


@pytest.fixture(scope="session")
def audit_log_queries() -> bool:
    return os.environ.get("DCH_AUDIT_LOG_QUERIES", "false").lower() in ("true", "1", "yes")


@pytest.fixture(scope="session")
def service_namespace() -> str:
    return os.environ.get("DCH_SERVICE_NAMESPACE", "")


def _flight_service_name(service_namespace: str) -> str:
    # The controller names Flight resources after the FlightService entry, so
    # the generic app.kubernetes.io/name=flight-service label does not match.
    configured_name = os.environ.get("DCH_FLIGHT_SERVICE_NAME")
    if configured_name:
        return configured_name

    services_result = subprocess.run(
        [
            "kubectl",
            "get",
            "service",
            "--namespace",
            service_namespace,
            '--output=jsonpath={range .items[*]}{.metadata.name}{"\\n"}{end}',
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    flight_services = [name for name in services_result.stdout.splitlines() if name.endswith("-flight")]
    if len(flight_services) == 1:
        return flight_services[0]

    pytest.fail(f"could not uniquely identify the Flight service in {service_namespace!r}")


@pytest.fixture(scope="session")
def metrics_from_pod(service_namespace: str) -> Callable[[str], str] | None:
    """Return a function that scrapes a service from an allowed monitoring namespace."""

    if os.environ.get("DCH_METRICS_FROM_POD", "").lower() not in ("1", "true", "yes"):
        return None
    if not service_namespace:
        pytest.fail("DCH_SERVICE_NAMESPACE is required for in-cluster metrics scraping")

    scraper_namespace = os.environ.get("DCH_METRICS_SCRAPER_NAMESPACE", "opendatahub-monitoring")
    scraper_pod = "dch-metrics-scraper"

    subprocess.run(
        [
            "kubectl",
            "create",
            "namespace",
            scraper_namespace,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    # Later sessions reuse the pod, e.g. run-stream-idle-test.sh after the main
    # suite, so it outlives a single session. activeDeadlineSeconds still bounds
    # its lifetime on a long-lived cluster; an expired pod is replaced below.
    scraper_label = "app.kubernetes.io/managed-by=dch-e2e-metrics"
    existing = subprocess.run(
        [
            "kubectl",
            "get",
            "pod",
            scraper_pod,
            "--namespace",
            scraper_namespace,
            "--ignore-not-found",
            "--output=json",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    reusable = False
    if existing.stdout.strip():
        pod = json.loads(existing.stdout)
        label_key, label_value = scraper_label.split("=")
        if pod["metadata"].get("labels", {}).get(label_key) != label_value:
            pytest.fail(
                f"pod {scraper_namespace}/{scraper_pod} exists but lacks the {scraper_label} label; "
                "delete it manually if it is a leftover scraper"
            )
        reusable = pod["status"].get("phase") == "Running"
        if not reusable:
            subprocess.run(
                [
                    "kubectl",
                    "delete",
                    "pod",
                    scraper_pod,
                    "--namespace",
                    scraper_namespace,
                    "--now",
                    "--wait=true",
                ],
                check=True,
                capture_output=True,
                text=True,
                timeout=60,
            )
    if not reusable:
        subprocess.run(
            [
                "kubectl",
                "run",
                scraper_pod,
                "--namespace",
                scraper_namespace,
                "--image=curlimages/curl:latest",
                "--restart=Never",
                f"--labels={scraper_label}",
                '--overrides={"spec": {"activeDeadlineSeconds": 10800}}',
                "--command",
                "--",
                "sh",
                "-c",
                "while true; do sleep 3600; done",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
    subprocess.run(
        [
            "kubectl",
            "wait",
            "--namespace",
            scraper_namespace,
            f"pod/{scraper_pod}",
            "--for=condition=Ready",
            "--timeout=120s",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=130,
    )

    def _service_name(service: str) -> str:
        if service == "flight-service":
            return _flight_service_name(service_namespace)

        service_result = subprocess.run(
            [
                "kubectl",
                "get",
                "service",
                "--namespace",
                service_namespace,
                f"--selector=app.kubernetes.io/name={service}",
                '--output=jsonpath={range .items[*]}{.metadata.name}{"\\n"}{end}',
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        service_names = [name for name in service_result.stdout.splitlines() if name]
        if len(service_names) != 1:
            pytest.fail(f"no {service} service found in {service_namespace!r} for metrics scraping")
        return service_names[0]

    def _scrape(service: str) -> str:
        service_name = _service_name(service)

        result = subprocess.run(
            [
                "kubectl",
                "exec",
                "--namespace",
                scraper_namespace,
                scraper_pod,
                "--",
                "curl",
                "--fail",
                "--silent",
                "--show-error",
                "--connect-timeout",
                "5",
                "--max-time",
                "15",
                f"http://{service_name}.{service_namespace}.svc:9090/metrics",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=20,
        )
        return result.stdout

    return _scrape


@pytest.fixture(scope="session")
def pod_logs_since(service_namespace: str):
    """Return parsed JSON logs for a service emitted after a UTC timestamp."""

    def _read(service: str, since: datetime) -> list[dict]:
        if not service_namespace:
            pytest.fail("DCH_SERVICE_NAMESPACE is required to read audit logs")
        container = {"rest-service": "rest-server", "flight-service": "flight-server"}.get(service)
        if container is None:
            pytest.fail(f"unsupported DCH service log source: {service}")
        since_utc = since.astimezone(UTC).isoformat().replace("+00:00", "Z")
        pod_result = subprocess.run(
            [
                "kubectl",
                "get",
                "pods",
                "--namespace",
                service_namespace,
                "--selector=app.kubernetes.io/part-of=data-connect-hub",
                "--output=json",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        pods = [
            item["metadata"]["name"]
            for item in json.loads(pod_result.stdout).get("items", [])
            if any(spec.get("name") == container for spec in item.get("spec", {}).get("containers", []))
        ]
        if not pods:
            pytest.fail(f"no pod with container {container!r} found in {service_namespace!r}")

        records = []
        errors: list[str] = []
        read_any = False
        for pod in pods:
            try:
                result = subprocess.run(
                    [
                        "kubectl",
                        "logs",
                        pod,
                        "--namespace",
                        service_namespace,
                        f"--container={container}",
                        f"--since-time={since_utc}",
                        "--tail=-1",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
            except subprocess.CalledProcessError as error:
                detail = (error.stderr or "").strip() or f"exit status {error.returncode}"
                errors.append(f"{pod}: {detail}")
                continue
            except subprocess.TimeoutExpired as error:
                errors.append(f"{pod}: timed out after {error.timeout} seconds")
                continue
            read_any = True
            for line in result.stdout.splitlines():
                with contextlib.suppress(json.JSONDecodeError):
                    record = json.loads(line)
                    if isinstance(record, dict):
                        records.append(record)
        if not read_any:
            pytest.fail(f"could not read {container!r} logs from any pod in {service_namespace!r}: {'; '.join(errors)}")
        return records

    return _read


@pytest.fixture(scope="session")
def tenant_id() -> str:
    return os.environ.get("DCH_TENANT_ID", "e2e-test")


@pytest.fixture(scope="session")
def neighbor_tenant_id() -> str:
    """A second tenant the e2e user can access, sharing the same DCH service.

    Tenancy tests use it to verify that resources in ``tenant_id`` stay
    invisible when the same caller switches ``X-Tenant-Id`` to this tenant.
    """
    return os.environ.get("DCH_NEIGHBOR_TENANT_ID", "")


@pytest.fixture(scope="session")
def global_namespace_id() -> str:
    """Namespace the global namespace tests label as global; empty when not prepared."""
    return os.environ.get("DCH_GLOBAL_NAMESPACE", "")


@pytest.fixture(scope="session")
def rest_service_account() -> str:
    return os.environ.get("DCH_REST_SA", "")


@pytest.fixture(scope="session")
def flight_service_account() -> str:
    return os.environ.get("DCH_FLIGHT_SA", "")


@pytest.fixture(scope="session")
def auth_token() -> str:
    return os.environ.get("DCH_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_secret_reader_auth_token() -> str:
    return os.environ.get("DCH_PERSONA_SECRET_READER_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_denied_auth_token() -> str:
    return os.environ.get("DCH_PERSONA_DENIED_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_reader_auth_token() -> str:
    """Token for an SA bound to the predefined ``dch-read`` ClusterRole."""
    return os.environ.get("DCH_PERSONA_READER_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_metadata_only_auth_token() -> str:
    """Token for an SA with connection metadata access but no ``data-store``."""
    return os.environ.get("DCH_PERSONA_METADATA_ONLY_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_data_store_only_auth_token() -> str:
    """Token for an SA with ``data-store`` access but no connection metadata."""
    return os.environ.get("DCH_PERSONA_DATA_STORE_ONLY_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_connections_only_auth_token() -> str:
    """Token for an SA with ``data-connections`` access but no ``data-connection-types``."""
    return os.environ.get("DCH_PERSONA_CONNECTIONS_ONLY_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_types_only_auth_token() -> str:
    """Token for an SA with ``data-connection-types`` access but no ``data-connections``."""
    return os.environ.get("DCH_PERSONA_TYPES_ONLY_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def persona_group_member_auth_token() -> str:
    """Token for an SA whose access in the tenant comes only from group RoleBindings."""
    return os.environ.get("DCH_PERSONA_GROUP_MEMBER_AUTH_TOKEN", "")


@pytest.fixture(scope="session")
def no_access_namespace() -> str:
    return os.environ.get("DCH_NO_ACCESS_NAMESPACE", "")


@pytest.fixture(scope="session")
def ca_cert() -> str | None:
    return os.environ.get("DCH_CA_CERT")


@pytest.fixture(scope="session")
def insecure() -> bool:
    return os.environ.get("DCH_INSECURE", "false").lower() in ("true", "1", "yes")


@pytest.fixture(scope="session")
def gateway_auth_required() -> bool:
    return os.environ.get("DCH_GATEWAY_AUTH_REQUIRED", "false").lower() in ("true", "1", "yes")


@pytest.fixture(scope="session")
def pg_secret() -> str | None:
    return os.environ.get("DCH_PG_SECRET") or None


@pytest.fixture(scope="session")
def s3_secret() -> str | None:
    return os.environ.get("DCH_S3_SECRET") or None


@pytest.fixture(scope="session")
def s3_csv_query() -> str | None:
    return os.environ.get("DCH_S3_CSV_QUERY") or None


@pytest.fixture(scope="session")
def s3_parquet_query() -> str | None:
    return os.environ.get("DCH_S3_PARQUET_QUERY") or None


@pytest.fixture(scope="session")
def s3_jsonl_query() -> str | None:
    return os.environ.get("DCH_S3_JSONL_QUERY") or None


@pytest.fixture(scope="session")
def s3_json_query() -> str | None:
    return os.environ.get("DCH_S3_JSON_QUERY") or None


@pytest.fixture(scope="session")
def s3_binary_path() -> str | None:
    return os.environ.get("DCH_S3_BINARY_PATH") or None


@pytest.fixture(scope="session")
def milvus_secret() -> str | None:
    return os.environ.get("DCH_MILVUS_SECRET") or None


@pytest.fixture(scope="session")
def milvus_fips_e2e(service_namespace: str) -> bool:
    """Verify Flight has strict FIPS enforcement before the Milvus FIPS test."""

    if os.environ.get("DCH_FIPS_MILVUS_E2E", "").lower() not in ("1", "true", "yes"):
        return False
    if not service_namespace:
        pytest.fail("DCH_SERVICE_NAMESPACE is required for the Milvus FIPS E2E test")

    flight_name = _flight_service_name(service_namespace)
    result = subprocess.run(
        [
            "kubectl",
            "get",
            "deployment",
            flight_name,
            "--namespace",
            service_namespace,
            "--output=json",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    deployment = json.loads(result.stdout)

    containers = deployment.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
    flight_containers = [container for container in containers if container.get("name") == "flight-server"]
    if len(flight_containers) != 1:
        pytest.fail("expected exactly one flight-server container in the Flight deployment")

    environment = {
        entry.get("name"): entry.get("value")
        for entry in flight_containers[0].get("env", [])
        if isinstance(entry, dict)
    }
    if environment.get("DCH_REQUIRE_FIPS") not in ("1", "true", "yes", "on"):
        pytest.fail("Flight must be configured with DCH_REQUIRE_FIPS=1 for the Milvus FIPS E2E test")

    return True


@pytest.fixture(scope="session")
def es_secret() -> str | None:
    return os.environ.get("DCH_ES_SECRET") or None


@pytest.fixture(scope="session")
def es_apikey_secret() -> str | None:
    return os.environ.get("DCH_ES_APIKEY_SECRET") or None


@pytest.fixture(scope="session")
def neo4j_secret() -> str | None:
    return os.environ.get("DCH_NEO4J_SECRET") or None


@pytest.fixture(scope="session")
def uri_secret() -> str | None:
    return os.environ.get("DCH_URI_SECRET") or None


@pytest.fixture(scope="session")
def sample_connector_enabled() -> bool:
    return os.environ.get("DCH_SAMPLE_CONNECTOR_ENABLED", "").lower() in ("true", "1", "yes")


@pytest.fixture(scope="session")
def sample_type_name() -> str:
    return os.environ.get("DCH_SAMPLE_TYPE_NAME", "sample")


@pytest.fixture(scope="session")
def sample_provider() -> str:
    return os.environ.get("DCH_SAMPLE_PROVIDER", "sample")


@pytest.fixture(scope="session")
def sample_secret() -> str | None:
    return os.environ.get("DCH_SAMPLE_SECRET") or None


@pytest.fixture(scope="session")
def dcs_cr_name() -> str:
    return os.environ.get("DCH_DCS_CR_NAME", "default-dcs")


# ---------------------------------------------------------------------------
# Client fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def dch_client(
    gateway_endpoint: str,
    tenant_id: str,
    auth_token: str,
    ca_cert: str | None,
    insecure: bool,
) -> DataConnectClient:
    client = DataConnectClient(
        gateway_endpoint,
        token=auth_token,
        tenant_id=tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
        max_retries=3,
        rest_timeout=15.0,
    )
    yield client  # type: ignore[misc]
    client.close()


@pytest.fixture(scope="session")
def rest_client(dch_client: DataConnectClient) -> DataConnectClient:
    """Alias of ``dch_client``, kept for readability in REST-only tests."""
    return dch_client


@pytest.fixture(scope="session")
def neighbor_client(
    gateway_endpoint: str,
    neighbor_tenant_id: str,
    auth_token: str,
    ca_cert: str | None,
    insecure: bool,
) -> DataConnectClient:
    """Client for the e2e user acting in the neighbor tenant."""
    if not neighbor_tenant_id:
        pytest.skip("DCH_NEIGHBOR_TENANT_ID not set")
    client = DataConnectClient(
        gateway_endpoint,
        token=auth_token,
        tenant_id=neighbor_tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
        max_retries=3,
        rest_timeout=15.0,
    )
    yield client  # type: ignore[misc]
    client.close()


@pytest.fixture(scope="session")
def sample_client(
    gateway_endpoint: str,
    tenant_id: str,
    auth_token: str,
    ca_cert: str | None,
    insecure: bool,
    sample_provider: str,
) -> DataConnectClient:
    """Client sending ``x-custom-provider`` on Flight requests so the Gateway
    routes them to the sample connector, mirroring the user-guide SDK flow."""
    client = DataConnectClient(
        gateway_endpoint,
        token=auth_token,
        tenant_id=tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
        custom_provider=sample_provider,
        max_retries=3,
        rest_timeout=15.0,
    )
    yield client  # type: ignore[misc]
    client.close()


@pytest.fixture(scope="session")
def secret_reader_client(
    gateway_endpoint: str,
    tenant_id: str,
    persona_secret_reader_auth_token: str,
    ca_cert: str | None,
    insecure: bool,
) -> DataConnectClient:
    """Client for the secret-reader SA.

    The runner gives this SA the same API access as the default e2e user
    plus read access to the PG connector secret, so secret-export tests can
    cover both outcomes of the service-side SubjectAccessReview.
    """
    if not persona_secret_reader_auth_token:
        pytest.skip("DCH_PERSONA_SECRET_READER_AUTH_TOKEN not set")
    client = DataConnectClient(
        gateway_endpoint,
        token=persona_secret_reader_auth_token,
        tenant_id=tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
        max_retries=3,
        rest_timeout=15.0,
    )
    yield client  # type: ignore[misc]
    client.close()


@pytest.fixture(scope="session")
def http_client(rest_url: str, ca_cert: str | None, insecure: bool) -> httpx.Client:
    if insecure:
        verify: str | bool = False
    elif ca_cert:
        verify = ca_cert
    else:
        verify = True
    client = httpx.Client(base_url=rest_url, timeout=10.0, verify=verify)
    yield client  # type: ignore[misc]
    client.close()


# ---------------------------------------------------------------------------
# Factory fixtures (auto-cleanup)
# ---------------------------------------------------------------------------


def _unique_name(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def _find_by_name(items: Sequence[object], name: str):
    """Return the first item whose ``name`` matches, or ``None``."""
    return next((item for item in items if item.name == name), None)


def _create_with_retry(
    create: Callable[[], _T],
    find: Callable[[], _T | None],
    *,
    attempts: int = 3,
    delay: float = 1.0,
) -> _T:
    """Create a resource, retrying on transient transport failures.

    A ``POST`` can fail with ``DCHConnectionError`` when the client reuses a
    pooled keep-alive connection that the Gateway closed first (the request is
    never delivered). Before each retry, look the resource up by its unique
    name and adopt it if the server did create it, so a retry can never
    duplicate resources.
    """
    for attempt in range(attempts):
        try:
            return create()
        except DCHConnectionError:
            if attempt == attempts - 1:
                raise
            existing = find()
            if existing is not None:
                return existing
            time.sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


def _create_connection_type_with_retry(client: DataConnectClient, name: str, **kwargs) -> ConnectionType:
    """``create_connection_type`` wrapped with a name-deduped retry."""

    def _create() -> ConnectionType:
        return client.create_connection_type(name=name, **kwargs)

    def _find() -> ConnectionType | None:
        return _find_by_name(client.list_connection_types(), name)

    return _create_with_retry(_create, _find)


def _create_connection_with_retry(client: DataConnectClient, name: str, **kwargs) -> DataConnection:
    """``create_connection`` wrapped with a name-deduped retry."""

    def _create() -> DataConnection:
        return client.create_connection(name=name, **kwargs)

    def _find() -> DataConnection | None:
        return _find_by_name(client.list_connections(), name)

    return _create_with_retry(_create, _find)


def _delete_secret(namespace: str, name: str) -> None:
    subprocess.run(
        ["kubectl", "delete", "secret", name, "--namespace", namespace, "--ignore-not-found"],
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


@contextlib.contextmanager
def _connection_type_factory(client: DataConnectClient):
    """Yield a connection type factory bound to *client*; delete created types on exit."""
    created_ids: list[str] = []

    def _factory(
        *,
        name: str | None = None,
        provider: str = "postgres",
        description: str | None = "e2e test connection type",
        credentials_fields: list[CredentialField] | None = None,
    ):
        ct = _create_connection_type_with_retry(
            client,
            name or _unique_name("e2e-ct"),
            provider=provider,
            description=description,
            credentials_fields=credentials_fields,
        )
        created_ids.append(ct.id)
        return ct

    try:
        yield _factory
    finally:
        for ct_id in reversed(created_ids):
            with contextlib.suppress(Exception):
                client.delete_connection_type(ct_id)


@contextlib.contextmanager
def _connection_factory(client: DataConnectClient, namespace: str):
    """Yield a connection factory bound to *client*; delete created connections on exit.

    *namespace* is the client's tenant namespace, where inline-credential
    secrets are created and therefore cleaned up.
    """
    created_ids: list[str] = []
    inline_secret_names: list[str] = []

    def _factory(
        *,
        name: str | None = None,
        connection_type_id: str,
        data_format: str = "tabular",
        credentials_ref=None,
        credentials: InlineCredentials | None = None,
        properties: dict[str, str] | None = None,
        description: str | None = None,
    ):
        conn = _create_connection_with_retry(
            client,
            name or _unique_name("e2e-conn"),
            connection_type_id=connection_type_id,
            data_format=data_format,
            credentials_ref=credentials_ref,
            credentials=credentials,
            properties=properties,
            description=description,
        )
        created_ids.append(conn.id)
        if credentials is not None:
            inline_secret_names.append(credentials.secret)
        return conn

    try:
        yield _factory
    finally:
        for conn_id in reversed(created_ids):
            with contextlib.suppress(Exception):
                client.delete_connection(conn_id)

        for secret_name in reversed(inline_secret_names):
            _delete_secret(namespace, secret_name)


@pytest.fixture()
def create_connection_type(rest_client: DataConnectClient):
    """Factory: creates connection types, deletes them after the test."""
    with _connection_type_factory(rest_client) as factory:
        yield factory


@pytest.fixture()
def create_connection(rest_client: DataConnectClient, tenant_id: str):
    """Factory: creates connections, deletes them after the test."""
    with _connection_factory(rest_client, tenant_id) as factory:
        yield factory


@pytest.fixture()
def create_neighbor_connection_type(neighbor_client: DataConnectClient):
    """Factory: creates connection types in the neighbor tenant, deletes them after the test."""
    with _connection_type_factory(neighbor_client) as factory:
        yield factory


@pytest.fixture()
def create_neighbor_connection(neighbor_client: DataConnectClient, neighbor_tenant_id: str):
    """Factory: creates connections in the neighbor tenant, deletes them after the test."""
    with _connection_factory(neighbor_client, neighbor_tenant_id) as factory:
        yield factory


# ---------------------------------------------------------------------------
# Flight query fixture (module-scoped)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def flight_client_factory(
    gateway_endpoint: str,
    auth_token: str,
    tenant_id: str,
    ca_cert: str | None,
    insecure: bool,
):
    """Factory that creates a raw pyarrow.flight client with headers for a given connection."""
    import pyarrow.flight as flight

    from data_connect_hub._flight import _grpc_proxy_options
    from data_connect_hub.client import _build_urls

    _, flight_url = _build_urls(gateway_endpoint)

    def _factory(
        connection_id: str, timeout: float | None = None
    ) -> tuple[flight.FlightClient, flight.FlightCallOptions]:
        kwargs: dict = {}
        if insecure:
            kwargs["disable_server_verification"] = True
        if ca_cert:
            kwargs["tls_root_certs"] = Path(ca_cert).read_bytes()
        # Same proxy resolution as the SDK, so these tests take the SDK's network path.
        proxy_options = _grpc_proxy_options(flight_url)
        if proxy_options:
            kwargs["generic_options"] = proxy_options

        client = flight.connect(flight_url, **kwargs)
        headers = [
            (b"x-data-connection-id", connection_id.encode()),
            (b"x-tenant-id", tenant_id.encode()),
            (b"authorization", f"Bearer {auth_token}".encode()),
        ]
        opts = flight.FlightCallOptions(headers=headers, timeout=timeout)
        return client, opts

    return _factory


@pytest.fixture(scope="module")
def pg_flight_connection(
    pg_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight SQL query tests.

    The K8s secret and test data are prepared by run-e2e.sh.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    if not pg_secret:
        pytest.skip("DCH_PG_SECRET not set (run e2e/run-e2e.sh first)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-pg-type"),
        provider="postgres",
        description="e2e query test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-pg-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=pg_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def pgvector_flight_connection(
    pg_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create a connection using the out-of-box PGVector connection type.

    Reuses the tenant PostgreSQL secret; run-e2e.sh seeds dch_e2e.embeddings
    when pgvector is installed or installable (hack/install-postgresql.sh
    --pgvector installs it).
    Returns the connection ID. Cleans up the connection after the module.
    """
    if not pg_secret:
        pytest.skip("DCH_PG_SECRET not set (run e2e/run-e2e.sh first)")

    ct = _find_by_name(rest_client.list_connection_types(), "PGVector")
    assert ct is not None, "out-of-box PGVector connection type not found"
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-pgvector-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=pg_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)


@pytest.fixture(scope="module")
def s3_flight_connection(
    s3_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight S3 query tests.

    The K8s secret is prepared by run-e2e.sh. S3 data must already exist.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    if not s3_secret:
        pytest.skip("DCH_S3_SECRET not set (set AWS credentials in env file)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-s3-type"),
        provider="s3",
        description="e2e S3 test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-s3-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=s3_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def milvus_flight_connection(
    milvus_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight Milvus query tests.

    The K8s secret is prepared by run-e2e.sh. Milvus data must already exist.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    if not milvus_secret:
        pytest.skip("DCH_MILVUS_SECRET not set (set DCH_MILVUS_URI in env file)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-milvus-type"),
        provider="milvus",
        description="e2e Milvus test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-milvus-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=milvus_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def es_flight_connection(
    es_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight Elasticsearch query tests.

    The K8s secret is prepared by run-e2e.sh. ES data must already exist.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    if not es_secret:
        pytest.skip("DCH_ES_SECRET not set (set DCH_ES_URI in env file)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-es-type"),
        provider="elasticsearch",
        description="e2e Elasticsearch test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-es-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=es_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def es_apikey_flight_connection(
    es_apikey_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection for Flight Elasticsearch API key auth tests.

    Uses an API key instead of basic auth. Skips if API key secret is not available.
    """
    if not es_apikey_secret:
        pytest.skip("DCH_ES_APIKEY_SECRET not set (ES API key not created)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-es-apikey-type"),
        provider="elasticsearch",
        description="e2e Elasticsearch API key test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-es-apikey-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=es_apikey_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def neo4j_flight_connection(
    neo4j_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight Neo4j query tests.

    The K8s secret is prepared by run-e2e.sh. Neo4j data must already exist.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    with _neo4j_connection(neo4j_secret, rest_client) as connection:
        yield connection


@pytest.fixture(scope="module")
def neo4j_observer_connection(
    neo4j_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """A second Neo4j connection, so its queries use a separate Flight connection pool."""
    with _neo4j_connection(neo4j_secret, rest_client) as connection:
        yield connection


@contextlib.contextmanager
def _neo4j_connection(neo4j_secret: str | None, rest_client: DataConnectClient) -> Iterator[str]:
    if not neo4j_secret:
        pytest.skip("DCH_NEO4J_SECRET not set (set DCH_NEO4J_URI in env file)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-neo4j-type"),
        provider="neo4j",
        description="e2e Neo4j test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-neo4j-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=neo4j_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


@pytest.fixture(scope="module")
def uri_flight_connection(
    uri_secret: str | None,
    rest_client: DataConnectClient,
) -> str:
    """Create connection type + connection for Flight URI query tests.

    The K8s secret and test HTTP(S) server are prepared by run-e2e.sh.
    Returns the connection ID. Cleans up REST resources after the module.
    """
    if not uri_secret:
        pytest.skip("DCH_URI_SECRET not set (set DCH_TENANT_URI_DEPLOY_SERVER=true in env file)")

    ct = _create_connection_type_with_retry(
        rest_client,
        name=_unique_name("e2e-uri-type"),
        provider="uri",
        description="e2e URI test",
    )
    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-uri-conn"),
        connection_type_id=ct.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=uri_secret),
        properties={},
    )

    yield conn.id

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
    with contextlib.suppress(Exception):
        rest_client.delete_connection_type(ct.id)


# ---------------------------------------------------------------------------
# Sample custom connector fixtures (user-guide flow)
# ---------------------------------------------------------------------------


def _find_connection_type(types: Sequence[ConnectionType], name: str, provider: str) -> ConnectionType | None:
    """Return the first connection type matching *name* and *provider*."""
    return next((ct for ct in types if ct.name == name and ct.provider == provider), None)


def _wait_for_connection_type_ready(client: DataConnectClient, type_id: str, timeout: float = 120.0) -> ConnectionType:
    """Poll until the type reports ``flight_ready``.

    The connection type exists once its InitDataConnectionType completes,
    but ``flight_ready`` flips only after the controller registers the
    sample Flight service with the REST service.
    """
    deadline = time.monotonic() + timeout
    ct = client.get_connection_type(type_id)
    while not ct.status.flight_ready and time.monotonic() < deadline:
        time.sleep(2.0)
        ct = client.get_connection_type(type_id)
    if not ct.status.flight_ready:
        pytest.fail(f"connection type '{type_id}' not flight_ready after {timeout:.0f}s")
    return ct


@pytest.fixture(scope="module")
def sample_connection_type(
    sample_connector_enabled: bool,
    rest_client: DataConnectClient,
    sample_type_name: str,
    sample_provider: str,
) -> ConnectionType:
    """The controller-registered sample connection type (user-guide shape).

    Created by dc-controller through the DataConnectService customConnectors
    entry (hack/ci/deploy-dch.sh). Looked up, not created: connection types
    are one-shot and owned by the cluster. Skips when the sample connector
    is not deployed.
    """
    if not sample_connector_enabled:
        pytest.skip("DCH_SAMPLE_CONNECTOR_ENABLED not set (sample connector not deployed)")

    deadline = time.monotonic() + 120.0
    ct = _find_connection_type(rest_client.list_connection_types(), sample_type_name, sample_provider)
    while ct is None and time.monotonic() < deadline:
        time.sleep(2.0)
        ct = _find_connection_type(rest_client.list_connection_types(), sample_type_name, sample_provider)
    if ct is None:
        pytest.fail(f"sample connection type '{sample_type_name}' was not registered after 120s")

    return _wait_for_connection_type_ready(rest_client, ct.id)


@pytest.fixture(scope="module")
def sample_connection(
    sample_connection_type: ConnectionType,
    sample_secret: str | None,
    rest_client: DataConnectClient,
) -> DataConnection:
    """Connection against the sample type; deleted after the module.

    The credentials secret is prepared by run-e2e.sh; its URI key matches
    the type's required credentials field, as in the user guide.
    """
    if not sample_secret:
        pytest.skip("DCH_SAMPLE_SECRET not set (run e2e/run-e2e.sh first)")

    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-sample-conn"),
        connection_type_id=sample_connection_type.id,
        data_format="tabular",
        credentials_ref=CredentialsRef(secret=sample_secret),
        properties={},
    )

    yield conn

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)


@pytest.fixture(scope="module")
def sample_binary_connection(
    sample_connection_type: ConnectionType,
    sample_secret: str | None,
    rest_client: DataConnectClient,
) -> DataConnection:
    """Binary-format connection against the sample type; deleted after the module.

    The sample connector serves `sample-data.bin` through `read_binary`, so
    this connection exercises the download path of a custom connector.
    """
    if not sample_secret:
        pytest.skip("DCH_SAMPLE_SECRET not set (run e2e/run-e2e.sh first)")

    conn = _create_connection_with_retry(
        rest_client,
        name=_unique_name("e2e-sample-bin-conn"),
        connection_type_id=sample_connection_type.id,
        data_format="binary",
        credentials_ref=CredentialsRef(secret=sample_secret),
        properties={},
    )

    yield conn

    with contextlib.suppress(Exception):
        rest_client.delete_connection(conn.id)
