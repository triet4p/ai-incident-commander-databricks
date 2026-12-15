"""Local contracts for the holdout-candidate cutover.

These tests read only the checked-in app configuration and exercise the
HTTP routing decision with fake legs: they prove the deployed config
names exactly the locked holdout tuple and the v2 function, that every
tool-name layer agrees, and that no producer-output route remains to
call the tool outside the resolver. They never contact Databricks and
are not platform evidence.
"""

from __future__ import annotations

import http.client
import importlib.util
import json
import sys
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

_APP_DIR = Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander"


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _APP_DIR / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


route = _load("incident_mcp_route_candidate", "mcp_route.py")
model_leg = _load("incident_model_leg_candidate", "model_leg.py")
investigate = _load("incident_investigate_candidate", "investigate_probe.py")
app = _load("incident_probe_app_candidate", "app.py")


def _app_env() -> dict[str, str]:
    """Parse the simple env list in app.yaml without a YAML dependency."""
    values: dict[str, str] = {}
    name: str | None = None
    for line in (_APP_DIR / "app.yaml").read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("- name:"):
            name = stripped.split(":", 1)[1].strip()
        elif name is not None and stripped.startswith("value:"):
            raw = stripped.split(":", 1)[1].strip()
            values[name] = raw.strip('"').strip("'")
            name = None
    return values


def test_tool_name_parity_across_route_model_and_producer_layers() -> None:
    assert route.FUNCTION_NAME == "read_incident_timeline_v2"
    assert model_leg.TOOL_NAME == route.FUNCTION_NAME
    assert investigate.TOOL_NAME == route.FUNCTION_NAME
    assert route.FUNCTION_FQN == (
        "ai_incident_commander.gold_layer.read_incident_timeline_v2"
    )
    assert route.MCP_CONNECTION_NAME == "gold-timeline-v2"
    assert investigate.MODES == frozenset({"direct", "on-demand"})


def test_app_config_approves_only_the_locked_holdout_tuple() -> None:
    env = _app_env()
    assert env["APP_MCP_FUNCTION_ID"] == route.FUNCTION_FQN
    assert env["APP_MCP_EXECUTION_MODE"] == "DEFINER"
    entries = json.loads(env[route.CASE_ALLOWLIST_ENV])
    assert entries == [
        {
            "case_id": "incident-b516f1abb361d29196c56f57",
            "split": "holdout",
            "incident_id": "incident-b516f1abb361d29196c56f57",
            "environment_id": "synthetic-production",
            "service_id": "checkout-api",
            "evidence_type": "ALERT_EVENT",
            "batch_id": "batch-aeed29fa8bfe485b047bf8c8",
            "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
            "window_start_utc": "2030-04-15T13:45:00Z",
            "window_end_utc": "2030-04-15T14:30:00Z",
            "default": True,
        }
    ]
    resolved = route.resolve_case_pin(env)
    assert resolved["split"] == "holdout"
    assert route.route_assertion({**env, "DATABRICKS_HOST": "ws.invalid"})[
        "status"
    ] == "OK"


def test_app_config_keeps_model_prompt_and_budget_pins() -> None:
    env = _app_env()
    assert env["APP_CONFIG_VERSION"] == "incident-app-config/v1"
    assert env["APP_PROMPT_VERSION"] == "incident-probe-prompt/v1"
    assert env["APP_MODEL_ADAPTER_CONFIG_ID"] == "opencode-go-t14"
    assert env["APP_MODEL_ID"] == "hy4-flash"
    assert env["APP_STEP2_MAX_TOKENS"] == "2048"


def test_producer_output_route_is_absent_and_calls_no_leg() -> None:
    calls: list[object] = []
    original_load = app._load_mcp_route
    app._MCP_ROUTE = None
    app._load_mcp_route = lambda: calls.append("route")  # type: ignore[assignment]
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_address[1], timeout=10
        )
        connection.request(
            "POST",
            "/probe/producer-output",
            body=json.dumps({}),
            headers={"Content-Type": "application/json"},
        )
        response = connection.getresponse()
        payload = json.loads(response.read())
        connection.close()
    finally:
        server.shutdown()
        server.server_close()
        app._load_mcp_route = original_load
    assert response.status == 404
    assert payload == {"status": "not_found"}
    assert calls == []
