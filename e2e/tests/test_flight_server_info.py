"""Flight SqlInfo metadata: verify server advertises correct capabilities."""

from __future__ import annotations

from data_connect_hub import DataConnectClient


class TestFlightServerInfo:
    def _get_info(
        self, gateway_endpoint: str, auth_token: str, tenant_id: str, ca_cert: str | None, insecure: bool
    ) -> dict:
        with DataConnectClient(
            gateway_endpoint,
            token=auth_token,
            tenant_id=tenant_id,
            ca_cert=ca_cert,
            insecure=insecure,
        ) as client:
            return client.server_info()

    def test_server_name(
        self, gateway_endpoint: str, auth_token: str, tenant_id: str, ca_cert: str | None, insecure: bool
    ) -> None:
        info = self._get_info(gateway_endpoint, auth_token, tenant_id, ca_cert, insecure)
        assert info.get("vendor_name") == "Data Connect Hub"

    def test_server_version(
        self, gateway_endpoint: str, auth_token: str, tenant_id: str, ca_cert: str | None, insecure: bool
    ) -> None:
        info = self._get_info(gateway_endpoint, auth_token, tenant_id, ca_cert, insecure)
        version = info.get("vendor_version")
        assert version is not None and len(version) > 0

    def test_arrow_version(
        self, gateway_endpoint: str, auth_token: str, tenant_id: str, ca_cert: str | None, insecure: bool
    ) -> None:
        info = self._get_info(gateway_endpoint, auth_token, tenant_id, ca_cert, insecure)
        assert info.get("vendor_arrow_version") == "1.3"
