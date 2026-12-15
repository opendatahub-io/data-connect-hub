"""Flight metrics tests: verify Prometheus metrics are exposed and populated.

Self-contained: calls server_info() to generate sql_info counters,
then verifies the metrics endpoint reflects those calls. CI scrapes from an
in-cluster pod; local runs use DCH_FLIGHT_METRICS_URL when configured.
"""

from __future__ import annotations

import re
from collections.abc import Callable

import httpx
import pytest

from data_connect_hub import DataConnectClient


@pytest.fixture(scope="module")
def metrics_body(
    gateway_endpoint: str,
    flight_metrics_url: str | None,
    auth_token: str,
    tenant_id: str,
    ca_cert: str | None,
    insecure: bool,
    metrics_from_pod: Callable[[str], str] | None,
) -> str:
    if not flight_metrics_url and metrics_from_pod is None:
        pytest.skip("DCH_FLIGHT_METRICS_URL not set")

    with DataConnectClient(
        gateway_endpoint,
        token=auth_token,
        tenant_id=tenant_id,
        ca_cert=ca_cert,
        insecure=insecure,
    ) as client:
        client.server_info()

    if metrics_from_pod is not None:
        return metrics_from_pod("flight-service")

    r = httpx.get(f"{flight_metrics_url}/metrics", timeout=10.0)
    assert r.status_code == 200, f"metrics endpoint returned {r.status_code}"
    return r.text


def _metric_value(body: str, name: str, labels: dict[str, str]) -> float | None:
    for line in body.splitlines():
        if not line.startswith(name + "{"):
            continue
        if all(f'{k}="{v}"' in line for k, v in labels.items()):
            match = re.search(r"\}\s+(\S+)$", line)
            if match:
                return float(match.group(1))
    return None


class TestFlightMetrics:
    def test_requests_total_exists(self, metrics_body: str) -> None:
        assert "dch_flight_requests_total" in metrics_body

    def test_duration_metric_exists(self, metrics_body: str) -> None:
        assert any(
            line.startswith("dch_flight_request_duration_seconds")
            for line in metrics_body.splitlines()
            if not line.startswith("#")
        )

    def test_get_flight_info_sql_info_ok(self, metrics_body: str) -> None:
        val = _metric_value(
            metrics_body,
            "dch_flight_requests_total",
            {"method": "arrow.flight.protocol.FlightService/GetFlightInfo", "operation": "sql_info", "status": "OK"},
        )
        assert val is not None and val > 0, f"GetFlightInfo/sql_info OK count should be > 0, got {val}"

    def test_active_requests_metric_present(self, metrics_body: str) -> None:
        # The in-flight gauge is only emitted as a sample while > 0, so check the
        # metric family is registered via its TYPE line.
        assert any(line.startswith("# TYPE dch_flight_requests_active gauge") for line in metrics_body.splitlines())
