"""Flight S3 binary download tests: download raw files from S3 via the binary protocol.

Uses the custom ``dataconnethub.opendatahub.io/download`` Flight command to
stream raw file bytes through ``get_flight_info`` / ``do_get``.

Requires AWS credentials in the env file and a binary test file on S3.
Skips automatically if S3 is not configured.
"""

from __future__ import annotations

import os

import pyarrow as pa
import pyarrow.flight as flight
import pytest
from google.protobuf.any_pb2 import Any as PbAny

from data_connect_hub import CredentialsRef
from tests.test_rest_check_connection import (
    FALLBACK_REGION_REFUSED,
    aws_endpoint_region,
    fallback_region_is_accepted,
)

DOWNLOAD_TYPE_URL = "dataconnethub.opendatahub.io/download"


def _download_descriptor(path: str) -> flight.FlightDescriptor:
    cmd = PbAny()
    cmd.type_url = DOWNLOAD_TYPE_URL
    cmd.value = path.encode("utf-8")
    return flight.FlightDescriptor.for_command(cmd.SerializeToString())


def _binary_download(
    client: flight.FlightClient,
    opts: flight.FlightCallOptions,
    path: str,
) -> bytes:
    info = client.get_flight_info(_download_descriptor(path), opts)
    assert len(info.endpoints) > 0

    reader = client.do_get(info.endpoints[0].ticket, opts)
    result = bytearray()
    for chunk in reader:
        col = chunk.data.column("data")
        for i in range(len(col)):
            result.extend(col[i].as_py())
    return bytes(result)


def _s3_connection(create_connection_type, create_connection, secret_env: str) -> str:
    """A connection on a region-variant secret prepared by run-e2e.sh."""
    secret = os.environ.get(secret_env)
    if not secret:
        pytest.skip(f"{secret_env} not set (set AWS credentials in env file)")
    connection_type = create_connection_type(provider="s3")
    connection = create_connection(
        connection_type_id=connection_type.id,
        credentials_ref=CredentialsRef(secret=secret),
    )
    return connection.id


class TestFlightS3Binary:
    def test_binary_download(
        self,
        s3_flight_connection: str,
        s3_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            data = _binary_download(client, opts, s3_binary_path)
            assert len(data) > 0
            assert data == b"binary-test-data-for-e2e\n"
        finally:
            client.close()

    def test_binary_download_schema(
        self,
        s3_flight_connection: str,
        s3_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        """Verify the response schema is a single Binary column named 'data'."""
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            cmd = PbAny()
            cmd.type_url = DOWNLOAD_TYPE_URL
            cmd.value = s3_binary_path.encode("utf-8")
            descriptor = flight.FlightDescriptor.for_command(cmd.SerializeToString())
            info = client.get_flight_info(descriptor, opts)

            schema = info.schema
            assert len(schema) == 1
            assert schema.field(0).name == "data"
            assert schema.field(0).type == pa.binary()
        finally:
            client.close()

    def test_binary_download_not_found(
        self,
        s3_flight_connection: str,
        s3_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        """Attempting to download a non-existent file returns an error."""
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set (need S3 configured)")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            cmd = PbAny()
            cmd.type_url = DOWNLOAD_TYPE_URL
            cmd.value = b"nonexistent/path/file.bin"
            descriptor = flight.FlightDescriptor.for_command(cmd.SerializeToString())

            with pytest.raises(pa.lib.ArrowKeyError):
                client.get_flight_info(descriptor, opts)
        finally:
            client.close()

    def test_binary_download_with_empty_region(
        self,
        s3_binary_path: str | None,
        flight_client_factory,
        create_connection_type,
        create_connection,
    ) -> None:
        """An empty region signs for the AWS endpoint's own region, us-east-1 elsewhere."""
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set")
        if not fallback_region_is_accepted():
            pytest.skip(FALLBACK_REGION_REFUSED)
        connection_id = _s3_connection(create_connection_type, create_connection, "DCH_S3_EMPTY_REGION_SECRET")

        client, opts = flight_client_factory(connection_id)
        try:
            assert _binary_download(client, opts, s3_binary_path) == b"binary-test-data-for-e2e\n"
        finally:
            client.close()

    def test_binary_download_wrong_region_is_a_config_error(
        self,
        s3_binary_path: str | None,
        flight_client_factory,
        create_connection_type,
        create_connection,
    ) -> None:
        """AWS refuses the HEAD with a bodiless 400; the bucket region header makes it a configuration error."""
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set")
        if aws_endpoint_region(os.environ.get("AWS_S3_ENDPOINT", "")) is None:
            pytest.skip("S3-compatible stores accept any signing region; needs a regional AWS endpoint")
        connection_id = _s3_connection(create_connection_type, create_connection, "DCH_S3_WRONG_REGION_SECRET")

        client, opts = flight_client_factory(connection_id)
        try:
            with pytest.raises(flight.FlightInternalError, match="connector configuration error"):
                client.get_flight_info(_download_descriptor(s3_binary_path), opts)
        finally:
            client.close()
