"""Offline regressions for E2E configuration; no live cluster is required.

Run: pytest --confcutdir=e2e/unit e2e/unit
"""

import ast
import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

TESTS = Path(__file__).parents[1] / "tests"


@pytest.fixture
def policy(monkeypatch):
    spec = importlib.util.spec_from_file_location("metrics_policy_under_test", TESTS / "test_metrics_policy.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("DCH_METRICS_FROM_POD", "true")
    monkeypatch.setenv("DCH_FLIGHT_SERVICE_NAME", "dch-test-flight")
    monkeypatch.setenv("DCH_METRICS_SCRAPER_IMAGE", "mirror/curl:test")
    return module


def test_denied_probe_uses_separate_pod_and_cleans_up(policy, monkeypatch):
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        if command[1] == "get":
            return subprocess.CompletedProcess(command, 0, stdout="dch-rest-service\n")
        if command[1] == "apply":
            manifest = json.loads(kwargs["input"])
            assert manifest["metadata"]["namespace"] == "no-access"
            assert manifest["metadata"]["name"].startswith("dch-metrics-denied-")
            assert manifest["spec"]["containers"][0]["image"] == "mirror/curl:test"
        if command[1] == "exec":
            assert command[command.index("--namespace") + 1] == "no-access"
            assert command[-1].endswith(".service-namespace.svc:9090/metrics")
            assert "--container=curl" in command
            return subprocess.CompletedProcess(command, 28, stderr="connection timed out")
        return subprocess.CompletedProcess(command, 0, stdout="")

    monkeypatch.setattr(policy.subprocess, "run", run)
    fixture = policy.unauthorized_metrics_targets.__wrapped__("service-namespace", "no-access")
    targets = next(fixture)
    policy.test_metrics_policy_denies_unauthorized_namespace("service-namespace", targets, 0)
    policy.test_metrics_policy_denies_unauthorized_namespace("service-namespace", targets, 1)
    fixture.close()
    assert calls[-1][:3] == ["kubectl", "delete", "pod"]
    assert calls[-1][3] == targets[1]


def test_unexpected_metrics_access_still_fails(policy, monkeypatch):
    monkeypatch.setattr(
        policy.subprocess, "run", lambda command, **kwargs: subprocess.CompletedProcess(command, 0, stderr="")
    )
    with pytest.raises(AssertionError, match="unexpectedly returned exit code 0"):
        policy.test_metrics_policy_denies_unauthorized_namespace(
            "service-namespace", ("no-access", "probe", ["rest", "flight"]), 0
        )


@pytest.mark.parametrize("namespace", ["", "service-namespace"])
def test_probe_requires_distinct_namespace(policy, namespace):
    fixture = policy.unauthorized_metrics_targets.__wrapped__("service-namespace", namespace)
    with pytest.raises(pytest.fail.Exception, match="requires a separate"):
        next(fixture)


def test_probe_is_cleaned_up_when_wait_fails(policy, monkeypatch):
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        if command[1] == "wait":
            raise subprocess.CalledProcessError(1, command, stderr="pod did not become Ready")
        return subprocess.CompletedProcess(command, 0, stdout="dch-rest-service\n")

    monkeypatch.setattr(policy.subprocess, "run", run)
    fixture = policy.unauthorized_metrics_targets.__wrapped__("service-namespace", "no-access")
    with pytest.raises(subprocess.CalledProcessError):
        next(fixture)
    assert calls[-1][:3] == ["kubectl", "delete", "pod"]


@pytest.mark.parametrize(
    "filename",
    [
        "test_flight_auth.py",
        "test_rest_auth.py",
        "test_flight_server_info.py",
        "test_flight_metrics.py",
        "test_tracing.py",
    ],
)
def test_direct_clients_receive_configured_ca(filename):
    calls = [
        node
        for node in ast.walk(ast.parse((TESTS / filename).read_text()))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "DataConnectClient"
    ]
    assert calls
    for call in calls:
        ca = next((keyword.value for keyword in call.keywords if keyword.arg == "ca_cert"), None)
        assert isinstance(ca, ast.Name) and ca.id == "ca_cert", f"{filename}:{call.lineno} drops the ca_cert fixture"
