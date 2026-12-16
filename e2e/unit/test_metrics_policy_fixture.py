"""Cluster-free regression checks for the metrics isolation E2E fixture."""

from __future__ import annotations

import json
import runpy
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest


@pytest.fixture
def policy(monkeypatch: pytest.MonkeyPatch) -> dict:
    monkeypatch.setenv("DCH_METRICS_FROM_POD", "true")
    monkeypatch.setenv("DCH_FLIGHT_SERVICE_NAME", "dch-flight")
    monkeypatch.setenv("DCH_METRICS_SCRAPER_IMAGE", "mirror.example/curl:test")
    return runpy.run_path(str(Path(__file__).parents[1] / "tests" / "test_metrics_policy.py"))


def test_probe_uses_separate_namespace_and_cleans_up(policy: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    run = Mock(return_value=subprocess.CompletedProcess([], 0, stdout="dch-rest\n", stderr=""))
    monkeypatch.setattr(subprocess, "run", run)
    fixture = policy["unauthorized_metrics_targets"].__wrapped__("services", "no-access")

    namespace, pod, services = next(fixture)

    assert namespace == "no-access"
    assert services == ["dch-rest", "dch-flight"]
    create = run.call_args_list[1]
    assert create.args[0] == ["kubectl", "create", "-f", "-"]
    manifest = json.loads(create.kwargs["input"])
    assert manifest["metadata"] == {"name": pod, "namespace": "no-access"}
    container = manifest["spec"]["containers"][0]
    assert container["image"] == "mirror.example/curl:test"
    assert container["securityContext"]["allowPrivilegeEscalation"] is False
    assert manifest["spec"]["automountServiceAccountToken"] is False
    assert "--for=condition=Ready" in run.call_args.args[0]

    with pytest.raises(StopIteration):
        next(fixture)

    assert run.call_args.args[0] == [
        "kubectl",
        "delete",
        "pod",
        pod,
        "--namespace",
        "no-access",
        "--ignore-not-found",
        "--wait=true",
        "--timeout=60s",
    ]


def test_probe_cleanup_on_readiness_failure(policy: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    error = subprocess.CalledProcessError(1, ["kubectl", "wait"])
    run = Mock(side_effect=[subprocess.CompletedProcess([], 0, stdout="dch-rest\n"), None, error, None])
    monkeypatch.setattr(subprocess, "run", run)
    fixture = policy["unauthorized_metrics_targets"].__wrapped__("services", "no-access")

    with pytest.raises(subprocess.CalledProcessError):
        next(fixture)

    assert run.call_args.args[0][:3] == ["kubectl", "delete", "pod"]


def test_creation_failure_does_not_delete_existing_pod(policy: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    error = subprocess.CalledProcessError(1, ["kubectl", "create"])
    run = Mock(side_effect=[subprocess.CompletedProcess([], 0, stdout="dch-rest\n"), error])
    monkeypatch.setattr(subprocess, "run", run)
    fixture = policy["unauthorized_metrics_targets"].__wrapped__("services", "no-access")

    with pytest.raises(subprocess.CalledProcessError):
        next(fixture)

    assert run.call_count == 2


@pytest.mark.parametrize("namespace", ["", "services"])
def test_requires_distinct_no_access_namespace(policy: dict, monkeypatch: pytest.MonkeyPatch, namespace: str) -> None:
    run = Mock()
    monkeypatch.setattr(subprocess, "run", run)
    fixture = policy["unauthorized_metrics_targets"].__wrapped__("services", namespace)

    with pytest.raises(pytest.fail.Exception, match="separate DCH_NO_ACCESS_NAMESPACE"):
        next(fixture)

    run.assert_not_called()


def test_flight_service_discovery(policy: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DCH_FLIGHT_SERVICE_NAME")
    run = Mock(
        side_effect=[
            subprocess.CompletedProcess([], 0, stdout="dch-rest\n"),
            subprocess.CompletedProcess([], 0, stdout="dch-rest\ndch-tenant-flight\n"),
            None,
            None,
            None,
        ]
    )
    monkeypatch.setattr(subprocess, "run", run)
    fixture = policy["unauthorized_metrics_targets"].__wrapped__("services", "no-access")

    assert next(fixture)[2] == ["dch-rest", "dch-tenant-flight"]
    fixture.close()


@pytest.mark.parametrize("target_index", [0, 1])
@pytest.mark.parametrize("exit_code", [7, 28])
def test_denied_checks_use_cross_namespace_service_names(
    policy: dict, monkeypatch: pytest.MonkeyPatch, target_index: int, exit_code: int
) -> None:
    run = Mock(return_value=subprocess.CompletedProcess([], exit_code, stderr="blocked"))
    monkeypatch.setattr(subprocess, "run", run)
    services = ["dch-rest", "dch-flight"]

    policy["test_metrics_policy_denies_unauthorized_namespace"](
        "services", ("no-access", "probe", services), target_index
    )

    command = run.call_args.args[0]
    assert command[:7] == ["kubectl", "exec", "--namespace", "no-access", "probe", "--container=curl", "--"]
    assert command[-1] == f"http://{services[target_index]}.services.svc:9090/metrics"


@pytest.mark.parametrize("exit_code", [0, 1, 6, 22, 126, 127])
def test_success_and_setup_errors_do_not_count_as_network_denial(
    policy: dict, monkeypatch: pytest.MonkeyPatch, exit_code: int
) -> None:
    run = Mock(return_value=subprocess.CompletedProcess([], exit_code, stderr="unexpected result"))
    monkeypatch.setattr(subprocess, "run", run)

    with pytest.raises(AssertionError, match="no-access"):
        policy["test_metrics_policy_denies_unauthorized_namespace"](
            "services", ("no-access", "probe", ["dch-rest", "dch-flight"]), 0
        )
