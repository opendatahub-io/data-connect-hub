"""Verify that non-monitoring namespaces cannot scrape service metrics."""

from __future__ import annotations

import json
import os
import subprocess
import uuid
from collections.abc import Iterator

import pytest


@pytest.fixture(scope="module")
def unauthorized_metrics_targets(
    service_namespace: str, no_access_namespace: str
) -> Iterator[tuple[str, str, list[str]]]:
    if os.environ.get("DCH_METRICS_FROM_POD", "").lower() not in ("1", "true", "yes"):
        pytest.skip("metrics policy test requires in-cluster scraping")
    if not service_namespace:
        pytest.skip("DCH_SERVICE_NAMESPACE not set")

    if not no_access_namespace or no_access_namespace == service_namespace:
        pytest.fail("metrics isolation requires a separate DCH_NO_ACCESS_NAMESPACE")

    rest_result = subprocess.run(
        [
            "kubectl",
            "get",
            "service",
            "--namespace",
            service_namespace,
            "--selector=app.kubernetes.io/name=rest-service",
            '--output=jsonpath={range .items[*]}{.metadata.name}{"\\n"}{end}',
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    rest_services = [name for name in rest_result.stdout.splitlines() if name]
    if len(rest_services) != 1:
        pytest.fail(f"no REST service found in {service_namespace!r}")
    rest_service = rest_services[0]

    flight_service = os.environ.get("DCH_FLIGHT_SERVICE_NAME")
    if not flight_service:
        services_result = subprocess.run(
            [
                "kubectl",
                "get",
                "service",
                "--namespace",
                service_namespace,
                '--output=jsonpath={range .items[*]}{.metadata.name}{"\\n"}{end}',
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        flight_services = [name for name in services_result.stdout.splitlines() if name.endswith("-flight")]
        if len(flight_services) != 1:
            pytest.fail(f"could not uniquely identify the Flight service in {service_namespace!r}")
        flight_service = flight_services[0]

    # A REST pod reaching its own Service can take the self/hairpin path. It
    # cannot establish whether an unauthorized workload can scrape metrics.
    pod = f"dch-metrics-denied-{uuid.uuid4().hex[:12]}"
    manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod, "namespace": no_access_namespace},
        "spec": {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [
                {
                    "name": "curl",
                    "image": os.environ.get("DCH_METRICS_SCRAPER_IMAGE", "curlimages/curl:latest"),
                    "command": ["sh", "-c", "sleep 600"],
                    "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
                    "resources": {
                        "requests": {"cpu": "10m", "memory": "16Mi"},
                        "limits": {"cpu": "100m", "memory": "64Mi"},
                    },
                }
            ],
        },
    }
    namespace_result = subprocess.run(
        ["kubectl", "get", "namespace", no_access_namespace, "--output=json"],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    annotations = json.loads(namespace_result.stdout).get("metadata", {}).get("annotations", {})
    if not annotations.get("openshift.io/sa.scc.uid-range"):
        # Kind cannot verify runAsNonRoot against the image's named curl_user.
        # OpenShift assigns an allowed numeric UID through SCC admission.
        manifest["spec"]["securityContext"]["runAsUser"] = 1000
    # A unique name and create (not apply) avoid adopting another run's pod.
    subprocess.run(
        ["kubectl", "create", "-f", "-"],
        input=json.dumps(manifest),
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    try:
        subprocess.run(
            [
                "kubectl",
                "wait",
                "--namespace",
                no_access_namespace,
                f"pod/{pod}",
                "--for=condition=Ready",
                "--timeout=120s",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=130,
        )
        yield no_access_namespace, pod, [rest_service, flight_service]
    finally:
        subprocess.run(
            [
                "kubectl",
                "delete",
                "pod",
                pod,
                "--namespace",
                no_access_namespace,
                "--ignore-not-found",
                "--wait=true",
                "--timeout=60s",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=70,
        )


@pytest.mark.parametrize("target_index", [0, 1], ids=["rest", "flight"])
def test_metrics_policy_denies_unauthorized_namespace(
    service_namespace: str,
    unauthorized_metrics_targets: tuple[str, str, list[str]],
    target_index: int,
) -> None:
    source_namespace, pod, services = unauthorized_metrics_targets
    result = subprocess.run(
        [
            "kubectl",
            "exec",
            "--namespace",
            source_namespace,
            pod,
            "--container=curl",
            "--",
            "curl",
            "--fail",
            "--silent",
            "--show-error",
            "--connect-timeout",
            "3",
            "--max-time",
            "5",
            f"http://{services[target_index]}.{service_namespace}.svc:9090/metrics",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )

    assert result.returncode in (7, 28), (
        f"metrics access from {source_namespace!r} unexpectedly returned exit code {result.returncode}: {result.stderr}"
    )
