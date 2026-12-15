"""Local contracts for the deployment probe app.

These tests use fake transports and inline env only: they prove the probe
fails closed without a secret or model pin, never copies provider content or
exception text into its output, reports reduced SDK errors and UTC probe
metadata, and reduces principal identifiers. They do not prove any Databricks
platform behavior.
"""

from __future__ import annotations

import hashlib
import http.client
import importlib.util
import json
import sys
import threading
import types
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

_APP_PATH = Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander" / "app.py"


def _load_app():
    spec = importlib.util.spec_from_file_location("incident_probe_app", _APP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


app = _load_app()

_SECRET = "test-secret-value-not-real"


def _env(**overrides: str) -> dict[str, str]:
    env = {
        "DATABRICKS_APP_NAME": "ai-incident-commander-app",
        "DATABRICKS_WORKSPACE_ID": "1234567890",
        "DATABRICKS_HOST": "https://workspace.example.invalid",
        "DATABRICKS_APP_PORT": "8001",
        "DATABRICKS_CLIENT_ID": "11111111-2222-3333-4444-555555555555",
        "APP_CONFIG_VERSION": "incident-app-config/v1",
        "APP_PROMPT_VERSION": "incident-probe-prompt/v1",
        "APP_MODEL_ADAPTER_CONFIG_ID": "opencode-go-t14",
        "APP_MODEL_ID": "hy4-flash",
        "APP_TRACE_SINK_ID": "mlflow-experiment:3151670112221752",
    }
    env.update(overrides)
    return env


def _install_fake_sdk(monkeypatch, workspace_client):
    sdk_module = types.ModuleType("databricks.sdk")
    sdk_module.WorkspaceClient = workspace_client
    databricks_module = types.ModuleType("databricks")
    databricks_module.__path__ = []
    databricks_module.sdk = sdk_module
    monkeypatch.setitem(sys.modules, "databricks", databricks_module)
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk_module)
    monkeypatch.setattr(app.importlib.util, "find_spec", lambda _name: object())


# --- reduced identifiers and the runtime assertion --------------------------


def test_reduced_identifier_matches_pin_hash_and_hides_full_value():
    client_id = _env()["DATABRICKS_CLIENT_ID"]
    reduced = app.reduced_identifier(client_id)
    assert reduced is not None
    assert reduced["sha256_prefix16"] == hashlib.sha256(client_id.encode()).hexdigest()[:16]
    assert reduced["suffix4"] == client_id[-4:]
    assert client_id not in json.dumps(reduced)
    assert app.reduced_identifier("") is None


def test_runtime_assertion_reports_pins_without_secret_value():
    assertion = app.runtime_assertion(
        _env(MODEL_API_KEY=_SECRET),
        identity_check=lambda: {"status": "OK", "user_name": "sp@example.invalid"},
        dependencies=lambda: {"databricks-sdk": {"present": True, "version": "x"}},
    )
    assert assertion["app_name"] == "ai-incident-commander-app"
    assert assertion["config_version"] == "incident-app-config/v1"
    assert assertion["prompt_version"] == "incident-probe-prompt/v1"
    assert assertion["model_adapter_config_id"] == "opencode-go-t14"
    assert assertion["model_id"] == "hy4-flash"
    assert assertion["trace_sink_id"] == "mlflow-experiment:3151670112221752"
    assert "bundle_sha256" not in assertion
    assert assertion["secret_resource_configured"] is True
    assert _SECRET not in json.dumps(assertion)
    assert _env()["DATABRICKS_CLIENT_ID"] not in json.dumps(assertion)




def test_sdk_identity_failure_surfaces_type_and_reduced_message(monkeypatch):
    message = "request failed for https://workspace.invalid/api?token=private-value"
    digest = hashlib.sha256(message.encode("utf-8")).hexdigest()[:16]

    class BrokenCurrentUser:
        def me(self):
            raise RuntimeError(message)

    class BrokenWorkspaceClient:
        def __init__(self):
            self.current_user = BrokenCurrentUser()

    _install_fake_sdk(monkeypatch, BrokenWorkspaceClient)

    result = app.sdk_identity_check()
    assert result == {
        "status": "SDK_CALL_FAILED",
        "error_type": "RuntimeError",
        "error_message_reduced": f"sha256:{digest}",
    }
    assert message not in json.dumps(result)


def test_sdk_identity_success_reports_sdk_user_and_me_session(monkeypatch):
    user = types.SimpleNamespace(
        user_name="app-service-principal@example.invalid",
        id="123456789012345",
    )
    calls = []

    class CurrentUser:
        def me(self):
            calls.append("me")
            return user

    class WorkspaceClient:
        def __init__(self):
            self.current_user = CurrentUser()

    _install_fake_sdk(monkeypatch, WorkspaceClient)

    result = app.sdk_identity_check()
    assert result == {
        "status": "OK",
        "user_name": user.user_name,
        "user_id": user.id,
    }
    assert calls == ["me"]


# --- bounded model probe -----------------------------------------------------


def test_model_probe_fails_closed_without_secret_resource_value():
    def transport(*_args):  # pragma: no cover - must never be reached
        raise AssertionError("transport called without a credential")

    result = app.run_model_probe({}, transport=transport)
    assert result["status"] == "SECRET_RESOURCE_MISSING"
    assert result["error_class"] == "NOT_ATTEMPTED"


def test_model_probe_fails_closed_without_model_pin():
    def transport(*_args):  # pragma: no cover - must never be reached
        raise AssertionError("transport called without a pinned model")

    result = app.run_model_probe(
        _env(MODEL_API_KEY=_SECRET, APP_MODEL_ID=""),
        transport=transport,
    )
    assert result == {
        "status": "MODEL_PIN_MISSING",
        "error_class": "CONFIGURATION_MISSING",
    }




def test_model_probe_discards_content_and_reports_only_counters():
    seen: dict[str, object] = {}

    def transport(url, body, headers, timeout_s):
        seen["url"] = url
        seen["payload"] = json.loads(body)
        seen["headers"] = dict(headers)
        return 200, {
            "choices": [
                {
                    "message": {"content": "provider text that must not leak"},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13},
        }

    result = app.run_model_probe(_env(MODEL_API_KEY=_SECRET), transport=transport)
    assert result["status"] == "OK"
    assert result["finish_reason"] == "stop"
    assert result["usage"] == {
        "input_tokens": 11,
        "output_tokens": 2,
        "total_tokens": 13,
    }
    assert "provider text that must not leak" not in json.dumps(result)
    assert _SECRET not in json.dumps(result)
    assert seen["payload"]["model"] == "hy4-flash"
    assert seen["payload"]["messages"][0]["content"] == app.PROBE_PROMPT


def test_model_probe_maps_quota_and_never_copies_exception_text():
    def quota_transport(*_args):
        return 402, {"error": {"type": "QuotaExceededError", "message": "pay up"}}

    result = app.run_model_probe(_env(MODEL_API_KEY=_SECRET), transport=quota_transport)
    assert result["status"] == "FAILED"
    assert result["error_class"] == "QUOTA_OR_BILLING"
    assert "pay up" not in json.dumps(result)

    def failing_transport(*_args):
        raise RuntimeError(f"boom with {_SECRET} inside")

    failed = app.run_model_probe(_env(MODEL_API_KEY=_SECRET), transport=failing_transport)
    assert failed["status"] == "TRANSPORT_FAILED"
    assert _SECRET not in json.dumps(failed)
    assert "boom" not in json.dumps(failed)


# --- HTTP surface ------------------------------------------------------------


@pytest.fixture()
def probe_server(monkeypatch):
    monkeypatch.setenv("APP_CONFIG_VERSION", "incident-app-config/v1")
    monkeypatch.delenv("MODEL_API_KEY", raising=False)
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()


def _request(port: int, method: str, path: str) -> tuple[int, dict]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        return response.status, json.loads(response.read().decode("utf-8"))
    finally:
        conn.close()


def test_http_probe_reports_utc_observation_and_deployment_id(probe_server, monkeypatch):
    runtime_assertion = app.runtime_assertion
    monkeypatch.setattr(
        app,
        "runtime_assertion",
        lambda env: runtime_assertion(
            env,
            identity_check=lambda: {"status": "OK"},
            dependencies=lambda: {},
        ),
    )

    status, body = _request(probe_server, "GET", "/probe")
    assert status == 200
    assert body["observed_at"].endswith("Z")
    observed_at = datetime.fromisoformat(body["observed_at"].replace("Z", "+00:00"))
    assert observed_at.utcoffset() == timezone.utc.utcoffset(observed_at)
    assert body["deployment_id"] == "not_exposed"


def test_http_health_and_unknown_paths(probe_server):
    status, body = _request(probe_server, "GET", "/health")
    assert (status, body) == (200, {"status": "ok"})
    status, body = _request(probe_server, "GET", "/nope")
    assert (status, body["status"]) == (404, "not_found")


def test_http_model_probe_without_secret_is_closed_label(probe_server):
    status, body = _request(probe_server, "POST", "/probe/model")
    assert status == 200
    assert body["status"] == "SECRET_RESOURCE_MISSING"


def _post_json(port: int, path: str, payload: dict) -> tuple[int, dict]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(
            "POST",
            path,
            body=json.dumps(payload),
            headers={"Content-Type": "application/json"},
        )
        response = conn.getresponse()
        return response.status, json.loads(response.read().decode("utf-8"))
    finally:
        conn.close()


def test_http_mcp_probe_rejects_missing_arguments_field(probe_server):
    for path in ("/probe/mcp", "/probe/mcp/denied-principal"):
        status, body = _post_json(probe_server, path, {})
        assert status == 200
        assert body["status"] == "REJECTED"
        assert body["reason"] == "ARGS_INVALID"
        assert body["result"] is None
        assert body["reference"] is None
        assert body["citation"] is None
