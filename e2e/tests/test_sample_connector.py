"""Sample custom connector tests: the user-guide verification flow.

Covers the "Verify the sample connection type" through "Get data from a
sample connection" steps of docs/user-guide/custom-connector.md against the
sample connector that hack/ci/deploy-dch.sh registers on the
DataConnectService: the controller-registered connection type, a connection
created against it, the readiness check, and Flight reads routed through
the Gateway by the ``x-custom-provider`` header. The sample also serves a
binary object: one test pins the fail-closed behavior of the REST proxy
route (CWE-522) while another exercises the working direct-Flight download
path, and test-credentials fails closed the same way the download does.

Skips automatically when the sample connector is not deployed
(DCH_SAMPLE_CONNECTOR_ENABLED unset, e.g. local runs without the CI deploy).
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.flight as flight
import pytest

from data_connect_hub import (
    ConnectionType,
    DataConnectClient,
    DataConnection,
    DCHAuthenticationError,
    DCHQueryError,
    DCHServerError,
)

QUERY = "SELECT * FROM test_prompts LIMIT 10"

# Mirrors DOWNLOAD_TYPE_URL in services/rest/src/clients/flight.rs and the
# payload in samples/custom-connector/src/connector.rs.
DOWNLOAD_TYPE_URL = "dataconnethub.opendatahub.io/download"
SAMPLE_BINARY_PATH = "sample-data.bin"
SAMPLE_BINARY_PAYLOAD = b"hello from the sample connector binary download\n"


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _encode_download_command(path: str) -> bytes:
    """Encode google.protobuf.Any{type_url, value} for the download command.

    The wire format is two length-delimited fields: tag 0x0A for the
    type_url string and 0x12 for the raw path bytes. The same encoding is
    the GetFlightInfo descriptor command and the DoGet ticket payload.
    """
    type_url = DOWNLOAD_TYPE_URL.encode()
    value = path.encode()
    return b"\x0a" + _varint(len(type_url)) + type_url + b"\x12" + _varint(len(value)) + value


class TestSampleConnector:
    def test_connection_type_matches_user_guide(
        self,
        sample_connection_type: ConnectionType,
        service_namespace: str,
        dcs_cr_name: str,
    ) -> None:
        """The registered type carries the connectionType from the CR patch."""
        ct = sample_connection_type
        assert ct.name == "sample"
        assert ct.provider == "sample"
        assert ct.label == "Sample"
        assert ct.description == "Sample custom connector"
        assert len(ct.credentials_fields) == 1
        field = ct.credentials_fields[0]
        assert field.name == "URI"
        assert field.label == "Connection URI"
        assert field.required is True
        assert field.type == "string"
        assert field.sensitive is False
        assert ct.status.flight_ready is True
        assert ct.status.flight_url == (f"https://dch-{dcs_cr_name}-sample.{service_namespace}.svc:8443")
        assert ct.status.supported_formats == ["tabular", "binary"]

    def test_readiness_transitions_to_ready(
        self,
        rest_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """The readiness check reaches the sample Flight service and flips the state."""
        assert sample_connection.status.state == "not_ready"
        rest_client.check_connection_readiness(sample_connection.id)
        conn = rest_client.get_connection(sample_connection.id)
        assert conn.status.state == "ready"

    def test_read_serves_static_rows(
        self,
        sample_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """custom_provider routes the read to the sample connector."""
        table = sample_client.read(QUERY, sample_connection.id)
        assert isinstance(table, pa.Table)
        rows = table.to_pydict()
        assert rows["id"] == [1, 2, 3]
        assert rows["message"][0] == "hello from the sample connector"
        assert rows["message"][1] == f"served for connection '{sample_connection.name}'"
        assert rows["message"][2] == "replace these rows with data from your source"

    def test_read_without_custom_provider_header_fails(
        self,
        dch_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """Without x-custom-provider the Gateway routes to the default Flight
        service, which has no sample connector registered."""
        with pytest.raises(DCHQueryError):
            dch_client.read(QUERY, sample_connection.id)

    def test_rest_binary_download_fails_closed(
        self,
        rest_client: DataConnectClient,
        sample_binary_connection: DataConnection,
    ) -> None:
        """The REST proxy download reaches only the platform Flight service.

        REST never presents its pod service-account token to a custom
        connector (a registrant-controlled pod must not capture it,
        CWE-522), and the download GetFlightInfo requires a token, so the
        proxied download fails closed with 401 even though the sample
        implements read_binary. Direct Flight clients carrying a user
        token can still download; this pins the REST-route limitation so a
        change that "fixes" it by leaking the token fails this test.
        """
        with pytest.raises(DCHAuthenticationError):
            b"".join(rest_client.download_binary(sample_binary_connection.id, "sample-data.bin"))

    def test_direct_flight_binary_download_serves_the_sample_object(
        self,
        sample_client: DataConnectClient,
        sample_binary_connection: DataConnection,
    ) -> None:
        """A direct Flight client with the user's token downloads from a custom connector.

        The REST proxy cannot reach custom connectors (see the fail-closed
        test above), but a client speaking Arrow Flight through the Gateway
        can: it issues the platform's download command as the GetFlightInfo
        descriptor, follows the returned ticket, and reads the single
        ``data`` Binary column. This is the working path for custom-connector
        binary downloads today, and the first end-to-end coverage of
        ``read_binary`` on a custom Flight service.
        """
        flight_client_wrapper = sample_client._require_flight()
        client = flight_client_wrapper._flight_connect()
        try:
            options = flight_client_wrapper._call_options(sample_binary_connection.id)
            command = _encode_download_command(SAMPLE_BINARY_PATH)
            info = client.get_flight_info(flight.FlightDescriptor.for_command(command), options)
            ticket = info.endpoints[0].ticket
            table = client.do_get(ticket, options).read_all()
        finally:
            client.close()

        data = b"".join(table.column("data").to_pylist())
        assert data == SAMPLE_BINARY_PAYLOAD

    def test_rest_credentials_test_fails_closed(
        self,
        rest_client: DataConnectClient,
        sample_connection_type: ConnectionType,
    ) -> None:
        """REST test-credentials reaches only the platform Flight service.

        Like the binary download, the proxied CheckCredentials DoAction
        would need REST's pod token to authenticate at a custom connector,
        and REST never presents it there (CWE-522). The flight layer
        rejects the tokenless call and the endpoint reports it as a failed
        credentials check; if the proxy ever started leaking the token this
        call would succeed instead.
        """
        with pytest.raises(DCHServerError) as exc_info:
            rest_client.test_credentials(sample_connection_type.id, {"URI": "sample://unused"})
        assert exc_info.value.status_code == 502

    def test_get_tables_lists_the_sample_table(
        self,
        sample_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """CommandGetTables reaches the sample Flight service through the Gateway.

        The platform wraps the connector's ``list_tables`` output into the
        Flight SQL result set; SQL clients and BI tools see the sample's
        single table.
        """
        table = sample_client.get_tables(sample_connection.id)
        assert isinstance(table, pa.Table)
        assert set(table.column_names) >= {"catalog_name", "db_schema_name", "table_name", "table_type"}
        assert table.column("table_name").to_pylist() == ["sample_data"]
        assert table.column("table_type").to_pylist() == ["TABLE"]

    def test_get_tables_include_schema_returns_the_table_layout(
        self,
        sample_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """include_schema=True returns valid IPC schema bytes for the table."""
        table = sample_client.get_tables(sample_connection.id, include_schema=True)
        assert "table_schema" in table.column_names
        assert table.num_rows == 1

        schema_bytes = table.column("table_schema")[0].as_py()
        assert schema_bytes is not None and len(schema_bytes) > 0

        schema = pa.ipc.read_schema(pa.BufferReader(schema_bytes))
        assert [f.name for f in schema] == ["id", "message"]

    def test_get_tables_filter_is_applied_by_the_connector(
        self,
        sample_client: DataConnectClient,
        sample_connection: DataConnection,
    ) -> None:
        """The platform does not re-filter: the connector must apply the LIKE
        pattern itself, so a non-matching pattern returns no rows and a
        matching one still returns the table."""
        matching = sample_client.get_tables(sample_connection.id, table_name_filter="sample_%")
        assert matching.column("table_name").to_pylist() == ["sample_data"]

        nonmatching = sample_client.get_tables(sample_connection.id, table_name_filter="nomatch%")
        assert nonmatching.num_rows == 0

    def test_direct_flight_binary_download_rejects_unknown_path(
        self,
        sample_client: DataConnectClient,
        sample_binary_connection: DataConnection,
    ) -> None:
        """An unknown path fails at GetFlightInfo, before any bytes move.

        ``can_read_binary`` runs during GetFlightInfo, so the sample's
        NotFound rejection surfaces as a flight error and no DoGet ticket is
        ever issued — the fail-fast contract the binary download limit
        relies on.
        """
        flight_client_wrapper = sample_client._require_flight()
        client = flight_client_wrapper._flight_connect()
        try:
            options = flight_client_wrapper._call_options(sample_binary_connection.id)
            command = _encode_download_command("nonexistent.bin")
            with pytest.raises((flight.FlightServerError, pa.ArrowKeyError)):
                client.get_flight_info(flight.FlightDescriptor.for_command(command), options)
        finally:
            client.close()

    def test_unauthenticated_direct_download_is_rejected(
        self,
        sample_client: DataConnectClient,
        sample_provider: str,
        tenant_id: str,
    ) -> None:
        """Anonymous callers on a custom Flight service get discovery and
        readiness, never downloads.

        The tokenless GetFlightInfo for the download command is rejected
        with Unauthenticated by the sample's auth middleware. This pins the
        security boundary: widening the anonymous allowance (or dropping
        the download RPCs from it) fails this test.
        """
        client = sample_client._require_flight()._flight_connect()
        try:
            options = flight.FlightCallOptions(
                headers=[
                    (b"x-tenant-id", tenant_id.encode()),
                    (b"x-custom-provider", sample_provider.encode()),
                ]
            )
            command = _encode_download_command(SAMPLE_BINARY_PATH)
            with pytest.raises(flight.FlightUnauthenticatedError):
                client.get_flight_info(flight.FlightDescriptor.for_command(command), options)
        finally:
            client.close()
