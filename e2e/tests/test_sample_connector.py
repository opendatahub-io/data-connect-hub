"""Sample custom connector tests: the user-guide verification flow.

Covers the "Verify the sample connection type" through "Get data from a
sample connection" steps of docs/user-guide/custom-connector.md against the
sample connector that hack/ci/deploy-dch.sh registers on the
DataConnectService: the controller-registered connection type, a connection
created against it, the readiness check, and Flight reads routed through
the Gateway by the ``x-custom-provider`` header.

Skips automatically when the sample connector is not deployed
(DCH_SAMPLE_CONNECTOR_ENABLED unset, e.g. local runs without the CI deploy).
"""

from __future__ import annotations

import pyarrow as pa
import pytest

from data_connect_hub import ConnectionType, DataConnectClient, DataConnection, DCHQueryError

QUERY = "SELECT * FROM test_prompts LIMIT 10"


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
        assert ct.status.supported_formats == ["tabular"]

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
