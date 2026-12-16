"""Tests for the unified DataConnectClient."""

from __future__ import annotations

import sys
from collections.abc import Generator
from inspect import signature
from typing import get_type_hints
from unittest.mock import MagicMock

import pytest

from data_connect_hub import _fips
from data_connect_hub.client import DataConnectClient, _build_urls
from data_connect_hub.exceptions import DCHConfigError, DCHFipsWarning

from .conftest import SAMPLE_CONNECTION_JSON


class TestContextManager:
    def test_sync_context_manager(self) -> None:
        with DataConnectClient("localhost") as client:
            assert client is not None


class TestConnectionsDelegation:
    def test_list_connections(self) -> None:
        client = DataConnectClient("localhost")
        client._rest.list_connections = MagicMock(return_value=[])  # type: ignore[method-assign]

        result = client.list_connections()
        assert result == []
        client._rest.list_connections.assert_called_once()

    def test_get_connection(self) -> None:
        from data_connect_hub.models import DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.get_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        result = client.get_connection("123")
        assert result.id == "123"

    def test_create_connection(self) -> None:
        from data_connect_hub.models import DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.create_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        from data_connect_hub.models import CredentialsRef

        result = client.create_connection(
            name="test-conn",
            connection_type_id="postgres",
            data_format="tabular",
            credentials_ref=CredentialsRef(secret="secret/test-conn"),
        )
        assert result.id == "123"

    def test_delete_connection(self) -> None:
        client = DataConnectClient("localhost")
        client._rest.delete_connection = MagicMock(return_value=None)  # type: ignore[method-assign]

        client.delete_connection("123")
        client._rest.delete_connection.assert_called_once_with("123")

    def test_additional_connection_operations(self) -> None:
        client = DataConnectClient("localhost")
        client._rest.export_connection = MagicMock(return_value=None)  # type: ignore[method-assign]
        client._rest.check_connection_readiness = MagicMock(return_value=None)  # type: ignore[method-assign]
        client._rest.download_binary = MagicMock(return_value=iter([b"data"]))  # type: ignore[method-assign]
        client._rest.test_credentials = MagicMock(return_value=None)  # type: ignore[method-assign]

        client.export_connection("123", "exported")
        client.check_connection_readiness("123")
        assert b"".join(client.download_binary("123", "model.bin")) == b"data"
        client.test_credentials("postgres", {"username": "user"})

        client._rest.export_connection.assert_called_once_with("123", "exported")
        client._rest.check_connection_readiness.assert_called_once_with("123")
        client._rest.download_binary.assert_called_once_with("123", "model.bin")
        request = client._rest.test_credentials.call_args[0][0]
        assert request.model_dump() == {
            "data_connection_type_id": "postgres",
            "credentials": {"username": "user"},
        }

    def test_download_binary_runtime_return_type(self) -> None:
        hints = get_type_hints(DataConnectClient.download_binary)
        assert hints["return"] == Generator[bytes, None, None]

    def test_create_connection_with_inline_credentials(self) -> None:
        from data_connect_hub.models import DataConnection, InlineCredentials

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.create_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        client.create_connection(
            name="test-conn",
            connection_type_id="postgres",
            data_format="tabular",
            credentials=InlineCredentials(secret="new-secret", properties={"username": "user"}),
        )
        request = client._rest.create_connection.call_args[0][0]
        assert request.credentials is not None
        assert request.credentials.secret == "new-secret"

    def test_create_connection_rejects_ambiguous_credentials(self) -> None:
        from data_connect_hub.models import CredentialsRef, InlineCredentials

        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="exactly one"):
            client.create_connection(
                name="test-conn",
                connection_type_id="postgres",
                data_format="tabular",
            )
        with pytest.raises(DCHConfigError, match="exactly one"):
            client.create_connection(
                name="test-conn",
                connection_type_id="postgres",
                data_format="tabular",
                credentials_ref=CredentialsRef(secret="existing"),
                credentials=InlineCredentials(secret="new", properties={}),
            )


class TestEmptyUpdateGuards:
    def test_update_connection_no_fields_raises(self) -> None:
        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="at least one field"):
            client.update_connection("123")

    def test_update_connection_type_no_fields_raises(self) -> None:
        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="at least one field"):
            client.update_connection_type("ct-1")

    def test_update_connection_with_credentials_ref(self) -> None:
        from data_connect_hub.models import DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.update_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        from data_connect_hub.models import CredentialsRef

        client.update_connection("123", credentials_ref=CredentialsRef(secret="secret/new"))
        req = client._rest.update_connection.call_args[0][1]
        assert req.credentials_ref == CredentialsRef(secret="secret/new")

    def test_update_connection_description_to_null(self) -> None:
        from data_connect_hub.models import DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.update_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        client.update_connection("123", description=None)
        request = client._rest.update_connection.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"description": None}

    def test_update_connection_omits_unset_description(self) -> None:
        from data_connect_hub.models import DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.update_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        client.update_connection("123", name="renamed")
        request = client._rest.update_connection.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"name": "renamed"}

    def test_create_connection_with_description(self) -> None:
        from data_connect_hub.models import CredentialsRef, DataConnection

        conn = DataConnection.model_validate(SAMPLE_CONNECTION_JSON)
        client = DataConnectClient("localhost")
        client._rest.create_connection = MagicMock(return_value=conn)  # type: ignore[method-assign]

        client.create_connection(
            name="test-conn",
            connection_type_id="postgres",
            data_format="tabular",
            credentials_ref=CredentialsRef(secret="existing"),
            description="Sales warehouse",
        )
        request = client._rest.create_connection.call_args[0][0]
        assert request.description == "Sales warehouse"

    def test_update_connection_type_description_to_null(self) -> None:
        from data_connect_hub.models import ConnectionType

        connection_type = ConnectionType(id="ct-1", name="postgres", provider="postgres")
        client = DataConnectClient("localhost")
        client._rest.update_connection_type = MagicMock(return_value=connection_type)  # type: ignore[method-assign]

        client.update_connection_type("ct-1", description=None)
        request = client._rest.update_connection_type.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"description": None}

    def test_update_connection_type_tags_to_null(self) -> None:
        from data_connect_hub.models import ConnectionType

        connection_type = ConnectionType(id="ct-1", name="postgres", provider="postgres")
        client = DataConnectClient("localhost")
        client._rest.update_connection_type = MagicMock(return_value=connection_type)  # type: ignore[method-assign]

        client.update_connection_type("ct-1", tags=None)
        request = client._rest.update_connection_type.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"tags": None}

    def test_update_connection_type_tags_with_values(self) -> None:
        from data_connect_hub.models import ConnectionType

        connection_type = ConnectionType(id="ct-1", name="postgres", provider="postgres")
        client = DataConnectClient("localhost")
        client._rest.update_connection_type = MagicMock(return_value=connection_type)  # type: ignore[method-assign]

        client.update_connection_type("ct-1", tags=["domain: database"])
        request = client._rest.update_connection_type.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"tags": ["domain: database"]}

    def test_update_connection_type_label_to_null(self) -> None:
        from data_connect_hub.models import ConnectionType

        connection_type = ConnectionType(id="ct-1", name="postgres", provider="postgres")
        client = DataConnectClient("localhost")
        client._rest.update_connection_type = MagicMock(return_value=connection_type)  # type: ignore[method-assign]

        client.update_connection_type("ct-1", label=None)
        request = client._rest.update_connection_type.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"label": None}

    def test_update_connection_type_label_with_value(self) -> None:
        from data_connect_hub.models import ConnectionType

        connection_type = ConnectionType(id="ct-1", name="postgres", provider="postgres")
        client = DataConnectClient("localhost")
        client._rest.update_connection_type = MagicMock(return_value=connection_type)  # type: ignore[method-assign]

        client.update_connection_type("ct-1", label="PostgreSQL Database")
        request = client._rest.update_connection_type.call_args[0][1]
        assert request.model_dump(exclude_unset=True) == {"label": "PostgreSQL Database"}

    def test_invalid_credential_test_request_is_sanitized(self) -> None:
        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="invalid credential test request") as exc_info:
            client.test_credentials("postgres", {"password": object()})  # type: ignore[dict-item]
        assert "object at" not in str(exc_info.value)


class TestFlightDelegation:
    def test_custom_provider_is_passed_to_flight_client(self) -> None:
        client = DataConnectClient("localhost", custom_provider="sample")

        assert client._flight_kwargs["custom_provider"] == "sample"

    @pytest.mark.parametrize("method_name", ["read", "read_batches", "read_pandas"])
    def test_query_methods_do_not_expose_parameters(self, method_name: str) -> None:
        assert "parameters" not in signature(getattr(DataConnectClient, method_name)).parameters

    def test_read(self) -> None:
        import pyarrow as pa

        table = pa.table({"col": [1, 2]})
        client = DataConnectClient("localhost")
        client._flight = MagicMock()
        client._flight.read.return_value = table

        result = client.read("SELECT 1", "conn-1")
        assert result.equals(table)
        client._flight.read.assert_called_once_with("SELECT 1", "conn-1")

    def test_read_batches(self) -> None:
        stream = MagicMock()
        client = DataConnectClient("localhost")
        client._flight = MagicMock()
        client._flight.read_batches.return_value = stream

        result = client.read_batches("SELECT 1", "conn-1")
        assert result is stream
        client._flight.read_batches.assert_called_once_with("SELECT 1", "conn-1")

    def test_read_pandas(self) -> None:
        import pandas as pd

        df = pd.DataFrame({"col": [1, 2]})
        client = DataConnectClient("localhost")
        client._flight = MagicMock()
        client._flight.read_pandas.return_value = df

        result = client.read_pandas("SELECT 1", "conn-1")
        assert isinstance(result, pd.DataFrame)
        client._flight.read_pandas.assert_called_once_with("SELECT 1", "conn-1")

    def test_server_info(self) -> None:
        client = DataConnectClient("localhost")
        client._flight = MagicMock()
        client._flight.server_info.return_value = {"vendor": "DCH"}

        result = client.server_info()
        assert result == {"vendor": "DCH"}
        client._flight.server_info.assert_called_once()


class TestTokenProviderGuard:
    def test_token_and_provider_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="Cannot specify both"):
            DataConnectClient(
                "localhost",
                token="tok",
                token_provider=lambda: "fresh",
            )

    def test_provider_only_accepted(self) -> None:
        client = DataConnectClient(
            "localhost",
            token_provider=lambda: "fresh",
        )
        assert client._rest._token_cache is not None
        assert client._flight_kwargs["token_provider"] is not None


class TestDerivedUrls:
    """The single *endpoint* must reach both sub-clients as the right scheme."""

    def test_rest_client_gets_https_url(self) -> None:
        client = DataConnectClient("gateway.example.com:8443")
        assert client._rest._base_url == "https://gateway.example.com:8443"

    def test_endpoint_accepted_as_keyword(self) -> None:
        client = DataConnectClient(endpoint="gateway.example.com:8443")
        assert client._rest._base_url == "https://gateway.example.com:8443"
        assert client._flight_kwargs["url"] == "grpc+tls://gateway.example.com:8443"

    def test_flight_client_gets_grpc_tls_url(self) -> None:
        client = DataConnectClient("gateway.example.com:8443")
        assert client._flight_kwargs["url"] == "grpc+tls://gateway.example.com:8443"
        assert client._require_flight()._url == "grpc+tls://gateway.example.com:8443"

    def test_scheme_in_input_is_normalized_to_tls(self) -> None:
        client = DataConnectClient("http://localhost:8080")
        assert client._rest._base_url == "https://localhost:8080"
        assert client._require_flight()._url == "grpc+tls://localhost:8080"


class TestLazyFlightClient:
    """``_flight`` is only built on first use so REST-only installs can import."""

    def test_not_constructed_eagerly(self) -> None:
        client = DataConnectClient("localhost")
        assert client._flight is None

    def test_constructed_on_first_use(self) -> None:
        client = DataConnectClient("localhost")
        first = client._require_flight()
        assert client._flight is first
        assert client._require_flight() is first

    def test_close_without_flight_use(self) -> None:
        client = DataConnectClient("localhost")
        client.close()  # must not build a FlightClient just to close it
        assert client._flight is None

    def test_close_after_flight_use(self) -> None:
        client = DataConnectClient("localhost")
        flight = MagicMock()
        client._flight = flight
        client.close()
        flight.close.assert_called_once()

    def test_missing_extra_raises_config_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import builtins

        real_import = builtins.__import__

        def fake_import(name: str, *args: object, **kwargs: object) -> object:
            if name.split(".")[0] in {"pyarrow"}:
                raise ModuleNotFoundError(f"No module named {name!r}", name=name.split(".")[0])
            return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

        for mod in [m for m in sys.modules if m.split(".")[0] in {"pyarrow"}]:
            monkeypatch.delitem(sys.modules, mod)
        monkeypatch.delitem(sys.modules, "data_connect_hub._flight", raising=False)
        monkeypatch.setattr(builtins, "__import__", fake_import)

        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="requires the 'flight' extra"):
            client.server_info()

    def test_broken_pyarrow_explains_load_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Red Hat pyarrow outside an RHOAI/AIPCC image: installed, but a system
        # library is missing. The error must not tell users to install the extra.
        import builtins

        real_import = builtins.__import__

        def fake_import(name: str, *args: object, **kwargs: object) -> object:
            if name.split(".")[0] == "pyarrow":
                raise ImportError("libthrift-0.24.0.so: cannot open shared object file")
            return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

        for mod in [m for m in sys.modules if m.split(".")[0] == "pyarrow"]:
            monkeypatch.delitem(sys.modules, mod)
        monkeypatch.delitem(sys.modules, "data_connect_hub._flight", raising=False)
        monkeypatch.setattr(builtins, "__import__", fake_import)

        client = DataConnectClient("localhost")
        with pytest.raises(DCHConfigError, match="pyarrow is installed but failed to load") as exc_info:
            client.server_info()
        assert "libthrift-0.24.0.so" in str(exc_info.value)
        assert "'flight' extra" not in str(exc_info.value)

    def test_missing_pyarrow_submodule_is_not_missing_extra(self) -> None:
        # pyarrow installed without Flight support: a submodule is missing, not the package.
        from data_connect_hub.client import _flight_import_error

        err = _flight_import_error(ModuleNotFoundError("No module named 'pyarrow._flight'", name="pyarrow._flight"))
        assert "failed to load" in str(err)

    def test_core_only_package_import_without_flight_extra(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import builtins
        import importlib

        real_import = builtins.__import__
        blocked = {"pyarrow"}

        def fake_import(name: str, *args: object, **kwargs: object) -> object:
            if name.split(".")[0] in blocked:
                raise ModuleNotFoundError(f"No module named {name!r}", name=name.split(".")[0])
            return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

        for mod in list(sys.modules):
            if mod.split(".")[0] in blocked:
                monkeypatch.delitem(sys.modules, mod, raising=False)
            if mod == "data_connect_hub" or mod.startswith("data_connect_hub."):
                monkeypatch.delitem(sys.modules, mod, raising=False)

        monkeypatch.setattr(builtins, "__import__", fake_import)

        import data_connect_hub

        importlib.reload(data_connect_hub)

        client = data_connect_hub.DataConnectClient("localhost")
        with pytest.raises(data_connect_hub.DCHConfigError, match="requires the 'flight' extra"):
            list(client.read_batches("SELECT 1", "conn-1"))


class TestRequireFips:
    @pytest.fixture
    def fips_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_fips, "_host_fips", lambda: True)
        monkeypatch.setattr(_fips, "_rest_tls", lambda: "fips")

    @pytest.fixture
    def non_fips_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_fips, "_host_fips", lambda: False)
        monkeypatch.setattr(_fips, "_rest_tls", lambda: "not-fips")

    @pytest.mark.usefixtures("non_fips_host")
    def test_off_by_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_fips, "_flight_system_openssl", lambda: False)
        client = DataConnectClient("localhost")
        assert client._require_fips is False
        client._require_flight()  # PyPI pyarrow is fine without require_fips

    @pytest.mark.usefixtures("non_fips_host")
    def test_non_fips_host_fails_at_creation(self) -> None:
        with pytest.raises(DCHConfigError, match="require_fips is set but the environment is not FIPS-compliant"):
            DataConnectClient("localhost", require_fips=True)

    @pytest.mark.usefixtures("non_fips_host")
    def test_env_var_enables(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DCH_REQUIRE_FIPS", "1")
        with pytest.raises(DCHConfigError, match="not FIPS-compliant"):
            DataConnectClient("localhost")

    @pytest.mark.usefixtures("non_fips_host")
    def test_explicit_false_overrides_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DCH_REQUIRE_FIPS", "1")
        assert DataConnectClient("localhost", require_fips=False)._require_fips is False

    def test_invalid_env_value(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DCH_REQUIRE_FIPS", "maybe")
        with pytest.raises(DCHConfigError, match="DCH_REQUIRE_FIPS"):
            DataConnectClient("localhost")

    def test_creation_does_not_import_pyarrow(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # REST-only installs must keep working: Flight is checked on first use.
        monkeypatch.setattr(_fips, "_host_fips", lambda: True)
        monkeypatch.setattr(_fips, "_rest_tls", lambda: "fips")

        def unexpected() -> None:
            raise AssertionError("Flight must not be checked when the client is created")

        monkeypatch.setattr(_fips, "_flight_system_openssl", unexpected)
        DataConnectClient("localhost", require_fips=True)

    @pytest.mark.usefixtures("fips_host")
    def test_insecure_warns_at_caller(self) -> None:
        with pytest.warns(DCHFipsWarning, match="insecure=True") as record:
            DataConnectClient("localhost", insecure=True, require_fips=True)
        assert record[0].filename == __file__

    @pytest.mark.usefixtures("fips_host")
    def test_bundled_pyarrow_fails_on_first_flight_use(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_fips, "_flight_system_openssl", lambda: False)
        client = DataConnectClient("localhost", require_fips=True)
        with pytest.raises(DCHConfigError, match="carries its own OpenSSL"):
            client.server_info()
        assert client._flight is None
        with pytest.raises(DCHConfigError, match="carries its own OpenSSL"):
            list(client.read_batches("SELECT 1", "conn-1"))

    @pytest.mark.usefixtures("fips_host")
    def test_system_pyarrow_builds_flight_client(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(_fips, "_flight_system_openssl", lambda: True)
        client = DataConnectClient("localhost", require_fips=True)
        assert client._require_flight() is client._flight
        assert client._flight is not None


class TestBuildUrls:
    def test_bare_host(self) -> None:
        rest, flight = _build_urls("gateway.example.com")
        assert rest == "https://gateway.example.com"
        assert flight == "grpc+tls://gateway.example.com"

    def test_host_with_port(self) -> None:
        rest, flight = _build_urls("gateway.example.com:8443")
        assert rest == "https://gateway.example.com:8443"
        assert flight == "grpc+tls://gateway.example.com:8443"

    def test_explicit_https_scheme(self) -> None:
        rest, flight = _build_urls("https://gateway.example.com:8443")
        assert rest == "https://gateway.example.com:8443"
        assert flight == "grpc+tls://gateway.example.com:8443"

    def test_explicit_grpc_tls_scheme(self) -> None:
        rest, flight = _build_urls("grpc+tls://gateway.example.com:8443")
        assert rest == "https://gateway.example.com:8443"
        assert flight == "grpc+tls://gateway.example.com:8443"

    @pytest.mark.parametrize("scheme", ["http", "grpc", "HTTP"])
    def test_plaintext_scheme_is_normalized_to_tls(self, scheme: str) -> None:
        """Only TLS is supported; a plaintext scheme in the input is discarded."""
        rest, flight = _build_urls(f"{scheme}://localhost:8080")
        assert rest == "https://localhost:8080"
        assert flight == "grpc+tls://localhost:8080"

    def test_ipv6_literal_keeps_brackets(self) -> None:
        rest, flight = _build_urls("[::1]:8443")
        assert rest == "https://[::1]:8443"
        assert flight == "grpc+tls://[::1]:8443"

    def test_ipv6_literal_without_port(self) -> None:
        rest, flight = _build_urls("https://[2001:db8::1]")
        assert rest == "https://[2001:db8::1]"
        assert flight == "grpc+tls://[2001:db8::1]"

    def test_ipv4_literal(self) -> None:
        rest, flight = _build_urls("127.0.0.1:8443")
        assert rest == "https://127.0.0.1:8443"
        assert flight == "grpc+tls://127.0.0.1:8443"

    def test_out_of_range_port_raises_config_error(self) -> None:
        with pytest.raises(DCHConfigError, match="invalid port"):
            _build_urls("gateway.example.com:99999")

    def test_zero_port_raises_config_error(self) -> None:
        """``:0`` must fail loudly rather than silently defaulting to 443."""
        with pytest.raises(DCHConfigError, match="invalid port"):
            _build_urls("gateway.example.com:0")

    def test_non_numeric_port_raises_config_error(self) -> None:
        with pytest.raises(DCHConfigError, match="invalid port"):
            _build_urls("gateway.example.com:https")

    def test_path_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="must not contain a path"):
            _build_urls("gateway.example.com:8443/api/v1alpha1/data")

    def test_credentials_raise_without_echoing_url(self) -> None:
        with pytest.raises(DCHConfigError, match="must not contain credentials") as excinfo:
            _build_urls("https://user:sekret@gateway.example.com")
        assert "sekret" not in str(excinfo.value)

    def test_query_string_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="query string or fragment"):
            _build_urls("gateway.example.com?tenant=foo")

    def test_strips_trailing_slash(self) -> None:
        rest, flight = _build_urls("gateway.example.com:8443/")
        assert rest == "https://gateway.example.com:8443"
        assert flight == "grpc+tls://gateway.example.com:8443"

    def test_strips_whitespace(self) -> None:
        rest, flight = _build_urls("  gateway.example.com  ")
        assert rest == "https://gateway.example.com"
        assert flight == "grpc+tls://gateway.example.com"

    def test_empty_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="must not be empty"):
            _build_urls("")

    def test_whitespace_only_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="must not be empty"):
            _build_urls("   ")

    def test_port_without_host_raises(self) -> None:
        with pytest.raises(DCHConfigError, match="unable to extract host"):
            _build_urls(":8443")

    def test_localhost(self) -> None:
        rest, flight = _build_urls("localhost")
        assert rest == "https://localhost"
        assert flight == "grpc+tls://localhost"
