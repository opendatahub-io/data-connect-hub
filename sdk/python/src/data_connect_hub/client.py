"""Unified DataConnectClient for REST and Flight SQL access."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from pydantic import ValidationError

from ._fips import enforce_client_fips, enforce_flight_fips, resolve_require_fips
from ._rest import RestClient
from .exceptions import DCHConfigError
from .models import (
    ConnectionType,
    CreateConnectionRequest,
    CreateConnectionTypeRequest,
    CredentialField,
    CredentialsRef,
    CredentialTestRequest,
    DataConnection,
    DataFormat,
    InlineCredentials,
    UpdateConnectionRequest,
    UpdateConnectionTypeRequest,
)

if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa

    from ._flight import FlightClient


class _UnsetType:
    pass


_UNSET = _UnsetType()


def _build_urls(endpoint: str) -> tuple[str, str]:
    """Derive REST and Flight SQL URLs from a single gateway *endpoint*.

    Accepts a bare host, ``host:port``, or a URL carrying a scheme; any scheme
    given is discarded.  Only TLS is supported (``https`` and ``grpc+tls``);
    the ``insecure`` flag on the client controls certificate verification, not
    the transport.

    Returns ``(rest_url, flight_url)``.
    """
    endpoint = endpoint.strip().rstrip("/")
    if not endpoint:
        raise DCHConfigError("endpoint must not be empty")

    parsed = urlparse(endpoint if "://" in endpoint else f"//{endpoint}", scheme="https")

    if parsed.username or parsed.password:
        raise DCHConfigError("endpoint must not contain credentials; pass a token or token_provider instead")

    try:
        hostname, port = parsed.hostname, parsed.port
    except ValueError as exc:
        raise DCHConfigError(f"invalid port in endpoint {endpoint!r}: {exc}") from exc

    # ``urlparse`` reports an explicit ``:0`` as port 0, which would otherwise
    # be indistinguishable from "no port" and silently fall back to 443.
    if port == 0:
        raise DCHConfigError(f"invalid port in endpoint {endpoint!r}: port must be between 1 and 65535")

    if not hostname:
        raise DCHConfigError(f"unable to extract host from endpoint: {endpoint!r}")
    if parsed.path:
        raise DCHConfigError(f"endpoint must not contain a path, got {parsed.path!r} in {endpoint!r}")
    if parsed.query or parsed.fragment:
        raise DCHConfigError(f"endpoint must not contain a query string or fragment: {endpoint!r}")

    # IPv6 literals lose their brackets via ``hostname``; restore them.
    netloc = f"[{hostname}]" if ":" in hostname else hostname
    if port is not None:
        netloc = f"{netloc}:{port}"

    return f"https://{netloc}", f"grpc+tls://{netloc}"


def _flight_import_error(exc: ImportError) -> DCHConfigError:
    """Explain why ``_flight`` failed to import.

    Only a missing pyarrow package means the ``flight`` extra isn't installed.
    Any other failure comes from an installed pyarrow that can't load, e.g.
    Red Hat pyarrow missing system libraries such as ``libthrift`` outside an
    RHOAI or AIPCC image; pointing at the extra would send users in circles.
    """
    if isinstance(exc, ModuleNotFoundError) and exc.name == "pyarrow":
        return DCHConfigError(
            "Flight SQL support requires the 'flight' extra: pip install \"data-connect-hub[flight]\""
        )
    return DCHConfigError(
        f"pyarrow is installed but failed to load: {type(exc).__name__}: {exc}. "
        "Red Hat pyarrow builds need the system libraries shipped in RHOAI workbench "
        "and AIPCC base images; data_connect_hub.fips_status() reports the installed build."
    )


class DataConnectClient:
    """Single entry point for all DCH interactions.

    Parameters
    ----------
    endpoint : str
        Gateway host or host:port (e.g. ``gateway.example.com:8443``).  A
        scheme is not required and is ignored if present.  The SDK derives
        the HTTPS and gRPC+TLS URLs automatically.  Only TLS endpoints are
        supported.
    token : str
        Static Bearer token value (without the "Bearer " prefix).
    token_provider : Callable[[], str], optional
        A callable that returns a valid Bearer token string.  The SDK calls
        this once and caches the result.  If a request receives a 401
        Unauthorized response, the SDK automatically refreshes the token
        by calling the provider again and retries the request.  Mutually
        exclusive with *token*.
    tenant_id : str
        Tenant identifier sent via ``x-tenant-id`` header.
    custom_provider : str, optional
        Custom connector provider sent via ``x-custom-provider`` for Flight
        requests routed through the shared Gateway.
    api_base : str
        API path prefix (default ``/api/v1alpha1/data``).
    rest_timeout : float
        HTTP request timeout in seconds (default 30.0).
    ca_cert : str, optional
        Path to a CA certificate file for TLS verification.
    insecure : bool
        Skip TLS certificate verification (default False).
    max_retries : int
        Maximum retry attempts for transient errors (default 3, 0 to disable).
    backoff_base : float
        Base delay in seconds for exponential backoff (default 0.5).
    backoff_max : float
        Maximum backoff delay in seconds (default 30.0).
    flight_timeout : float, optional
        Deadline in seconds for each Flight SQL RPC.  For queries, the deadline
        covers the whole result stream.
    require_fips : bool, optional
        Fail instead of running TLS outside the host's FIPS-validated
        OpenSSL.  When set, creating the client raises
        :class:`DCHConfigError` unless the host is in FIPS mode and Python's
        ``ssl`` uses the system OpenSSL with the FIPS provider enforced, and
        the first Flight call raises it unless ``pyarrow.flight`` uses the
        system OpenSSL (e.g. pyarrow from the Red Hat AI Python index).
        ``insecure=True`` emits a :class:`DCHFipsWarning`.  Defaults to the
        ``DCH_REQUIRE_FIPS`` environment variable (``1``/``true``/``yes``/
        ``on``), else False.  See :func:`fips_status`.
    """

    def __init__(
        self,
        endpoint: str,
        token: str = "",
        tenant_id: str = "",
        *,
        custom_provider: str | None = None,
        token_provider: Callable[[], str] | None = None,
        api_base: str = "/api/v1alpha1/data",
        rest_timeout: float = 30.0,
        ca_cert: str | None = None,
        insecure: bool = False,
        max_retries: int = 3,
        backoff_base: float = 0.5,
        backoff_max: float = 30.0,
        flight_timeout: float | None = None,
        require_fips: bool | None = None,
    ) -> None:
        if token and token_provider:
            raise DCHConfigError(
                "Cannot specify both 'token' and 'token_provider'."
                " Please provide either a static token or a token_provider callable, not both."
            )

        rest_url, flight_url = _build_urls(endpoint)

        self._require_fips = resolve_require_fips(require_fips)
        if self._require_fips:
            enforce_client_fips(insecure=insecure)

        self._rest = RestClient(
            url=rest_url,
            token=token,
            tenant_id=tenant_id,
            token_provider=token_provider,
            api_base=api_base,
            timeout=rest_timeout,
            ca_cert=ca_cert,
            insecure=insecure,
            max_retries=max_retries,
            backoff_base=backoff_base,
            backoff_max=backoff_max,
        )

        # Built on first use: ``_flight`` imports pyarrow at module scope,
        # which only the ``[flight]`` extra installs.  Deferring the import
        # keeps the package importable on a REST-only install.
        self._flight: FlightClient | None = None
        self._flight_kwargs: dict[str, Any] = {
            "url": flight_url,
            "token": token,
            "tenant_id": tenant_id,
            "custom_provider": custom_provider,
            "token_provider": token_provider,
            "timeout": flight_timeout,
            "ca_cert": ca_cert,
            "insecure": insecure,
        }

    def _require_flight(self) -> FlightClient:
        if self._flight is None:
            try:
                from ._flight import FlightClient
            except ImportError as exc:
                raise _flight_import_error(exc) from exc
            if self._require_fips:
                enforce_flight_fips()
            self._flight = FlightClient(**self._flight_kwargs)
        return self._flight

    # -- context manager --

    def __enter__(self) -> DataConnectClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close underlying clients."""
        self._rest.close()
        if self._flight is not None:
            self._flight.close()

    # -- Connections --

    def list_connections(self) -> list[DataConnection]:
        return self._rest.list_connections()

    def get_connection(self, connection_id: str) -> DataConnection:
        return self._rest.get_connection(connection_id)

    def create_connection(
        self,
        *,
        name: str,
        connection_type_id: str,
        data_format: DataFormat,
        credentials_ref: CredentialsRef | None = None,
        credentials: InlineCredentials | None = None,
        properties: dict[str, str] | None = None,
        description: str | None = None,
    ) -> DataConnection:
        if (credentials_ref is None) == (credentials is None):
            raise DCHConfigError("exactly one of credentials_ref or credentials must be provided")
        try:
            req = CreateConnectionRequest(
                name=name,
                description=description,
                data_connection_type_id=connection_type_id,
                format=data_format,
                credentials_ref=credentials_ref,
                credentials=credentials,
                properties=properties or {},
            )
        except ValidationError as exc:
            raise DCHConfigError("invalid connection request") from exc
        return self._rest.create_connection(req)

    def update_connection(
        self,
        connection_id: str,
        *,
        name: str | None = None,
        connection_type_id: str | None = None,
        data_format: DataFormat | None = None,
        credentials_ref: CredentialsRef | None = None,
        properties: dict[str, str] | None = None,
        description: str | _UnsetType | None = _UNSET,
    ) -> DataConnection:
        """Update a connection; pass ``description=None`` to clear it."""
        if description is _UNSET and all(
            v is None for v in (name, connection_type_id, data_format, credentials_ref, properties)
        ):
            raise DCHConfigError("at least one field must be provided for update")
        updates: dict[str, object] = {}
        if name is not None:
            updates["name"] = name
        if description is not _UNSET:
            updates["description"] = description
        if connection_type_id is not None:
            updates["data_connection_type_id"] = connection_type_id
        if data_format is not None:
            updates["format"] = data_format
        if credentials_ref is not None:
            updates["credentials_ref"] = credentials_ref
        if properties is not None:
            updates["properties"] = properties
        req = UpdateConnectionRequest.model_validate(updates)
        return self._rest.update_connection(connection_id, req)

    def delete_connection(self, connection_id: str) -> None:
        self._rest.delete_connection(connection_id)

    def export_connection(self, connection_id: str, secret_name: str) -> None:
        self._rest.export_connection(connection_id, secret_name)

    def check_connection_readiness(self, connection_id: str) -> None:
        self._rest.check_connection_readiness(connection_id)

    def download_binary(self, connection_id: str, path: str) -> Generator[bytes, None, None]:
        """Yield binary chunks, closing the response when exhausted or closed."""
        return self._rest.download_binary(connection_id, path)

    def test_credentials(self, connection_type_id: str, credentials: dict[str, str]) -> None:
        try:
            request = CredentialTestRequest(data_connection_type_id=connection_type_id, credentials=credentials)
        except ValidationError as exc:
            raise DCHConfigError("invalid credential test request") from exc
        self._rest.test_credentials(request)

    # -- Connection Types --

    def list_connection_types(self) -> list[ConnectionType]:
        return self._rest.list_connection_types()

    def get_connection_type(self, type_id: str) -> ConnectionType:
        return self._rest.get_connection_type(type_id)

    def create_connection_type(
        self,
        *,
        name: str,
        provider: str,
        label: str | None = None,
        description: str | None = None,
        credentials_fields: list[CredentialField] | None = None,
        tags: list[str] | None = None,
    ) -> ConnectionType:
        req = CreateConnectionTypeRequest(
            name=name,
            label=label,
            provider=provider,
            description=description,
            credentials_fields=credentials_fields or [],
            tags=tags,
        )
        return self._rest.create_connection_type(req)

    def update_connection_type(
        self,
        type_id: str,
        *,
        name: str | None = None,
        label: str | _UnsetType | None = _UNSET,
        provider: str | None = None,
        description: str | _UnsetType | None = _UNSET,
        credentials_fields: list[CredentialField] | None = None,
        tags: list[str] | _UnsetType | None = _UNSET,
    ) -> ConnectionType:
        """Update a connection type; pass ``description=None``, ``label=None``, or ``tags=None`` to clear them."""
        if (
            name is None
            and label is _UNSET
            and provider is None
            and description is _UNSET
            and credentials_fields is None
            and tags is _UNSET
        ):
            raise DCHConfigError("at least one field must be provided for update")

        updates: dict[str, object] = {}
        if name is not None:
            updates["name"] = name
        if label is not _UNSET:
            updates["label"] = label
        if provider is not None:
            updates["provider"] = provider
        if description is not _UNSET:
            updates["description"] = description
        if credentials_fields is not None:
            updates["credentials_fields"] = credentials_fields
        if tags is not _UNSET:
            updates["tags"] = tags
        req = UpdateConnectionTypeRequest.model_validate(updates)
        return self._rest.update_connection_type(type_id, req)

    def delete_connection_type(self, type_id: str) -> None:
        self._rest.delete_connection_type(type_id)

    # -- Flight SQL queries --

    def read(self, sql: str, connection_id: str) -> pa.Table:
        """Execute *sql* via Flight SQL and return the full result as a PyArrow Table."""
        return self._require_flight().read(sql, connection_id)

    def read_batches(self, sql: str, connection_id: str) -> Generator[pa.RecordBatch, None, None]:
        """Execute *sql* via Flight SQL and return a streaming iterator of RecordBatches.

        Yields one :class:`pyarrow.RecordBatch` per iteration.  The
        underlying cursor and connection are closed automatically when the
        generator is exhausted or closed::

            for batch in client.read_batches("SELECT ...", "conn-1"):
                process(batch)

        If processing pauses long enough to fill the transport buffers and
        exceed the connector's ``readTimeout`` (default 30 seconds), iteration
        can raise :class:`DCHTimeoutError` after yielding partial results.
        Close the generator if you stop reading early.
        """
        return self._require_flight().read_batches(sql, connection_id)

    def read_pandas(self, sql: str, connection_id: str) -> pd.DataFrame:
        """Execute *sql* via Flight SQL and return the result as a pandas DataFrame."""
        return self._require_flight().read_pandas(sql, connection_id)

    def get_tables(
        self,
        connection_id: str,
        *,
        table_name_filter: str | None = None,
        include_schema: bool = False,
    ) -> pa.Table:
        """Retrieve table metadata via Flight SQL ``CommandGetTables``."""
        return self._require_flight().get_tables(
            connection_id, table_name_filter=table_name_filter, include_schema=include_schema
        )

    def server_info(self) -> dict[str, Any]:
        """Return Flight SQL server metadata."""
        return self._require_flight().server_info()
