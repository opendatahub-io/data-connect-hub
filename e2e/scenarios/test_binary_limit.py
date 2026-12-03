"""Verify binary downloads are rejected when they exceed the configured limit.

Runs after hack/ci/run-binary-limit-test.sh patches the DataConnectService CR
with a binary download limit between the two seeded files: api/binary.dat is
21 bytes and api/tiny.dat is 5 bytes, so only the larger one is rejected.
"""

from __future__ import annotations

import json
import os

import pytest

from data_connect_hub import DataConnectClient, DCHHTTPError


class TestBinaryDownloadSizeLimit:
    def test_oversized_binary_download_rejected_with_413(
        self,
        rest_client: DataConnectClient,
        uri_flight_connection: str,
        uri_secret: str | None,
    ) -> None:
        if not os.getenv("DCH_BINARY_LIMIT_BYTES"):
            pytest.skip("DCH_BINARY_LIMIT_BYTES not set (run via hack/ci/run-binary-limit-test.sh)")
        if not uri_secret:
            pytest.skip("DCH_URI_SECRET not set")

        with pytest.raises(DCHHTTPError) as exc_info:
            b"".join(rest_client.download_binary(uri_flight_connection, "api/binary.dat"))
        assert exc_info.value.status_code == 413
        body = json.loads(exc_info.value.body)
        assert body["code"] == "payload_too_large"
        assert body["message"] == "The response exceeds the configured limit"

    def test_binary_download_within_limit_succeeds(
        self,
        rest_client: DataConnectClient,
        uri_flight_connection: str,
        uri_secret: str | None,
    ) -> None:
        if not os.getenv("DCH_BINARY_LIMIT_BYTES"):
            pytest.skip("DCH_BINARY_LIMIT_BYTES not set (run via hack/ci/run-binary-limit-test.sh)")
        if not uri_secret:
            pytest.skip("DCH_URI_SECRET not set")

        assert b"".join(rest_client.download_binary(uri_flight_connection, "api/tiny.dat")) == b"tiny\n"
