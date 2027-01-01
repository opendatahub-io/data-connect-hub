"""Flight S3 binary download tests: download raw files from S3 via the binary protocol.

Uses the ``DownloadBinary`` Flight action, which streams raw file bytes as
``do_action`` results.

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

DOWNLOAD_ACTION = "DownloadBinary"
S3_LARGE_BINARY_SIZE = 10 * 1024 * 1024
# Default connector chunk_size: Flight caps each download message at it.
DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024


def s3_large_binary_content() -> bytes:
    """The bytes e2e/scripts/seed-s3-data.sh writes: ``seq 0 1500000 | head -c 10485760``."""
    return "".join(f"{i}\n" for i in range(1_500_001)).encode()[:S3_LARGE_BINARY_SIZE]


def _download_chunks(
    client: flight.FlightClient,
    opts: flight.FlightCallOptions,
    path: str,
) -> list[bytes]:
    action = flight.Action(DOWNLOAD_ACTION, path.encode("utf-8"))
    return [result.body.to_pybytes() for result in client.do_action(action, opts)]


def _binary_download(
    client: flight.FlightClient,
    opts: flight.FlightCallOptions,
    path: str,
) -> bytes:
    return b"".join(_download_chunks(client, opts, path))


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

    def test_download_binary_action_is_listed(
        self,
        s3_flight_connection: str,
        flight_client_factory,
    ) -> None:
        client, opts = flight_client_factory(s3_flight_connection)
        try:
            assert DOWNLOAD_ACTION in {action.type for action in client.list_actions(opts)}
        finally:
            client.close()

    def test_legacy_download_command_is_rejected(
        self,
        s3_flight_connection: str,
        s3_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        """The former get_flight_info/do_get download command is no longer served."""
        if not s3_binary_path:
            pytest.skip("DCH_S3_BINARY_PATH not set")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            cmd = PbAny()
            cmd.type_url = "dataconnethub.opendatahub.io/download"
            cmd.value = s3_binary_path.encode("utf-8")
            descriptor = flight.FlightDescriptor.for_command(cmd.SerializeToString())
            with pytest.raises(pa.ArrowNotImplementedError):
                client.get_flight_info(descriptor, opts)
        finally:
            client.close()

    def test_large_binary_download_streams_in_order(
        self,
        s3_flight_connection: str,
        s3_large_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        """A multi-message download arrives complete and in order, each message within chunk_size."""
        if not s3_large_binary_path:
            pytest.skip("DCH_S3_LARGE_BINARY_PATH not set")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            chunks = _download_chunks(client, opts, s3_large_binary_path)
        finally:
            client.close()
        assert len(chunks) > 1
        assert all(0 < len(chunk) <= DEFAULT_CHUNK_SIZE for chunk in chunks)
        data = b"".join(chunks)
        assert len(data) == S3_LARGE_BINARY_SIZE
        assert data == s3_large_binary_content()

    def test_empty_binary_download_returns_no_results(
        self,
        s3_flight_connection: str,
        s3_empty_binary_path: str | None,
        flight_client_factory,
    ) -> None:
        if not s3_empty_binary_path:
            pytest.skip("DCH_S3_EMPTY_BINARY_PATH not set")

        client, opts = flight_client_factory(s3_flight_connection)
        try:
            assert _download_chunks(client, opts, s3_empty_binary_path) == []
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
            with pytest.raises(pa.lib.ArrowKeyError):
                _download_chunks(client, opts, "nonexistent/path/file.bin")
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
                _download_chunks(client, opts, s3_binary_path)
        finally:
            client.close()
