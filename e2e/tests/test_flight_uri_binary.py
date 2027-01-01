"""Flight URI binary download tests: download raw files from HTTP via the binary protocol.

Uses the ``DownloadBinary`` Flight action, which streams raw file bytes as
``do_action`` results.

Requires a URI test server deployed in the cluster.
Skips automatically if URI is not configured.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.flight as flight
import pytest


def _binary_download(
    client: flight.FlightClient,
    opts: flight.FlightCallOptions,
    path: str,
) -> bytes:
    action = flight.Action("DownloadBinary", path.encode("utf-8"))
    return b"".join(result.body.to_pybytes() for result in client.do_action(action, opts))


class TestFlightUriBinary:
    def test_binary_download(
        self,
        uri_flight_connection: str,
        flight_client_factory,
    ) -> None:
        client, opts = flight_client_factory(uri_flight_connection)
        try:
            data = _binary_download(client, opts, "api/binary.dat")
            assert len(data) > 0
            assert data == b"binary-test-data-for-e2e\n"
        finally:
            client.close()

    def test_binary_download_not_found(
        self,
        uri_flight_connection: str,
        flight_client_factory,
    ) -> None:
        """Attempting to download a non-existent path returns an error."""
        client, opts = flight_client_factory(uri_flight_connection)
        try:
            with pytest.raises(pa.lib.ArrowKeyError):
                _binary_download(client, opts, "nonexistent/path.bin")
        finally:
            client.close()
