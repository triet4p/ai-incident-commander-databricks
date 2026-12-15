"""Local contracts for the app's managed-MCP route.

Everything here uses inline, synthetic probe input and fake MCP objects: these
tests prove the argument guard, pinned-slice checks and hard trace join only.
They never contact Databricks and are not platform evidence.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "apps"
    / "ai-incident-commander"
    / "mcp_route.py"
)
_spec = importlib.util.spec_from_file_location("incident_mcp_route_test", _MODULE_PATH)
route = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(route)

def _holdout_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "case_id": route.PINNED_SLICE["incident_id"],
        "split": "holdout",
        "incident_id": route.PINNED_SLICE["incident_id"],
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "evidence_type": "ALERT_EVENT",
        "batch_id": route.PINNED_SLICE["source_batch_id"],
        "diagnostic_cutoff_utc": route.PINNED_SLICE["diagnostic_cutoff_utc"],
        "window_start_utc": route.PINNED_SLICE["event_time_start_utc"],
        "window_end_utc": route.PINNED_SLICE["event_time_end_exclusive_utc"],
        "default": True,
    }
    entry.update(overrides)
    return entry


ENV = {
    "DATABRICKS_HOST": "https://workspace.invalid",
    "APP_MCP_FUNCTION_ID": route.FUNCTION_FQN,
    "APP_MCP_EXECUTION_MODE": "DEFINER",
    route.CASE_ALLOWLIST_ENV: json.dumps([_holdout_entry()]),
}


def inline_row(**overrides: object) -> dict[str, object]:
    """Minimal inline row: contract values plus invented identifiers only."""
    row: dict[str, object] = {
        "incident_id": route.PINNED_SLICE["incident_id"],
        "diagnostic_cutoff_utc": route.PINNED_SLICE["diagnostic_cutoff_utc"],
        "evidence_type": "ALERT_EVENT",
        "evidence_id": "alert-event-inline",
        "source_version": 1,
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "event_time_utc": "2030-04-15T14:10:00Z",
        "source_available_at_utc": "2030-04-15T14:15:00Z",
        "observation_summary": "INLINE_PAYLOAD_MUST_NOT_LEAK",
        "metric_name": "inline_metric",
        "measurement_value": 1,
        "measurement_unit": "count",
        "source_name": "inline_source",
        "source_record_id": "record-inline",
        "source_batch_id": route.PINNED_SLICE["source_batch_id"],
        "payload_sha256": "a" * 64,
        "business_sha256": "b" * 64,
        "contract_version": "v1",
        "generator_version": "inline",
        "seed": 1,
        "ingested_at_utc": "2030-04-15T14:16:00Z",
    }
    row.update(overrides)
    return row


class FakeTool:
    def __init__(
        self,
        rows: list[dict[str, object]],
        *,
        name: str = route.FUNCTION_NAME,
        args: dict[str, object] | None = None,
    ) -> None:
        self.name = name
        self.args = route.CLOSED_ARGUMENTS if args is None else args
        self.rows = rows
        self.calls: list[dict[str, object]] = []

    async def ainvoke(self, arguments: dict[str, object]) -> str:
        self.calls.append(dict(arguments))
        return json.dumps({"result": self.rows})


class FakeClient:
    def __init__(self, tools: list[FakeTool]) -> None:
        self.tools = tools
        self.server_name: str | None = None

    async def get_tools(self, server_name: str | None = None) -> list[FakeTool]:
        self.server_name = server_name
        return self.tools


class FakeServer:
    url = route.expected_server_url(ENV)
    name = route.MCP_CONNECTION_NAME


def probe(
    *,
    arguments: object = None,
    rows: list[dict[str, object]] | None = None,
    tools: list[FakeTool] | None = None,
    env: dict[str, str] | None = None,
    case_pin: dict[str, object] | None = None,
    run_id: str = "run_fixed",
    call_id: str = "call_fixed",
):
    arguments = (
        {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}
        if arguments is None
        else arguments
    )
    tool = tools[0] if tools is not None else FakeTool(rows or [inline_row()])
    client = FakeClient(tools if tools is not None else [tool])
    server_kwargs: dict[str, object] = {}

    def server_factory(**kwargs: object) -> FakeServer:
        server_kwargs.update(kwargs)
        return FakeServer()

    response = route.run_mcp_probe(
        arguments,
        env=env or ENV,
        workspace_client_factory=lambda: object(),
        server_factory=server_factory,
        client_factory=lambda servers: client,
        run_id_factory=lambda: run_id,
        call_id_factory=lambda: call_id,
        case_pin=case_pin,
    )
    return response, tool, client, server_kwargs


def test_closed_arguments_accept_only_pinned_values() -> None:
    assert route.validate_arguments({}) == {}
    assert route.validate_arguments({"p_service_id": "checkout-api"}) == {
        "p_service_id": "checkout-api"
    }
    for invalid in (
        {"sql": "SELECT 1"},
        {"p_service_id": "payments-api"},
        {"incident_id": route.PINNED_SLICE["incident_id"]},
        {"p_evidence_type": True},
        {"p_service_id": ["checkout-api"]},
    ):
        with pytest.raises(route.RouteRejected) as error:
            route.validate_arguments(invalid)
        assert error.value.reason in {"ARGS_INVALID", "ARG_OUT_OF_CONTRACT"}
        assert not any(str(value) in str(error.value) for value in invalid.values())


def test_route_assertion_uses_pinned_fqn_and_function_endpoint() -> None:
    assertion = route.route_assertion(ENV)
    assert assertion["status"] == "OK"
    assert assertion["function_fqn"] == route.FUNCTION_FQN
    assert assertion["mcp_server_url"] == (
        "https://workspace.invalid/api/2.0/mcp/functions/"
        "ai_incident_commander/gold_layer/read_incident_timeline_v2"
    )
    assert assertion["execution_mode"] == "DEFINER"
    assert assertion["closed_arguments"] == route.CLOSED_ARGUMENTS
    assert (
        route.route_assertion({**ENV, "APP_MCP_FUNCTION_ID": "other.function"})[
            "status"
        ]
        == "PIN_MISMATCH"
    )
    assert route.route_assertion({"DATABRICKS_HOST": "http://invalid"})["reason"] == (
        "HOST_SCHEME_REJECTED"
    )


@pytest.mark.parametrize(
    "raw_host,expected",
    [
        (
            "dbc-test.cloud.databricks.com",
            "https://dbc-test.cloud.databricks.com/api/2.0/mcp/functions/"
            "ai_incident_commander/gold_layer/read_incident_timeline_v2",
        ),
        (
            "https://dbc-test.cloud.databricks.com",
            "https://dbc-test.cloud.databricks.com/api/2.0/mcp/functions/"
            "ai_incident_commander/gold_layer/read_incident_timeline_v2",
        ),
        (
            "https://dbc-test.cloud.databricks.com/",
            "https://dbc-test.cloud.databricks.com/api/2.0/mcp/functions/"
            "ai_incident_commander/gold_layer/read_incident_timeline_v2",
        ),
    ],
)
def test_runtime_hostname_is_normalized_without_changing_pinned_path(
    raw_host: str, expected: str
) -> None:
    env = {**ENV, "DATABRICKS_HOST": raw_host}
    assert route.expected_server_url(env) == expected
    assertion = route.route_assertion(env)
    assert assertion["status"] == "OK"
    assert assertion["mcp_server_url"] == expected


@pytest.mark.parametrize(
    "raw_host,reason",
    [
        ("http://dbc-test.cloud.databricks.com", "HOST_SCHEME_REJECTED"),
        ("ftp://dbc-test.cloud.databricks.com", "HOST_SCHEME_REJECTED"),
        ("http:/dbc-test.cloud.databricks.com", "HOST_SCHEME_REJECTED"),
        ("//dbc-test.cloud.databricks.com", "HOST_SCHEME_REJECTED"),
        ("dbc-test.cloud.databricks.com/x", "HOST_PIN_MISSING"),
        ("user@dbc-test.cloud.databricks.com", "HOST_PIN_MISSING"),
        ("dbc-test.cloud.databricks.com:8443", "HOST_PIN_MISSING"),
        ("dbc-test.cloud.databricks.com?x=1", "HOST_PIN_MISSING"),
        ("", "HOST_PIN_MISSING"),
    ],
)
def test_non_https_schemes_and_host_injection_are_rejected(
    raw_host: str, reason: str
) -> None:
    with pytest.raises(route.RouteRejected) as error:
        route.expected_server_url({**ENV, "DATABRICKS_HOST": raw_host})
    assert error.value.reason == reason
    assertion = route.route_assertion({**ENV, "DATABRICKS_HOST": raw_host})
    assert assertion["status"] == "REJECTED"
    assert assertion["reason"] == reason


def test_positive_probe_forwards_closed_arguments_and_joins_identifiers() -> None:
    response, tool, client, server_kwargs = probe()

    assert response["status"] == "OK"
    assert response["run_id"] == "run_fixed"
    assert response["mcp_call_id"] == "call_fixed"
    assert tool.calls == [route.CLOSED_ARGUMENTS]
    assert client.server_name == route.MCP_CONNECTION_NAME
    assert server_kwargs["catalog"] == "ai_incident_commander"
    assert server_kwargs["schema"] == "gold_layer"
    assert server_kwargs["function_name"] == route.FUNCTION_NAME
    assert response["route"]["execution_mode"] == "DEFINER"

    reference = response["reference"]
    citation = response["citation"]
    trace = response["trace_event"]
    assert response["result"]["evidence_id"] == "alert-event-inline"
    assert "observation_summary" not in response["result"]
    assert "measurement_value" not in response["result"]
    assert "INLINE_PAYLOAD_MUST_NOT_LEAK" not in json.dumps(response)
    assert reference["ref_id"] == trace["result_ref_id"]
    assert citation["citation_id"] == trace["citation_id"]
    assert citation["ref_id"] == reference["ref_id"]
    assert trace["run_id"] == response["run_id"]
    assert trace["mcp_call_id"] == response["mcp_call_id"]
    assert trace["source_ids"] == reference["source_ids"]
    assert "observed_at" not in trace


@pytest.mark.parametrize(
    "arguments",
    [
        {"p_service_id": "payments-api"},
        {"sql": "SELECT * FROM ai_incident_commander.gold_layer.incident_timeline"},
        {"p_evidence_type": "ALERT_EVENT", "cutoff_utc": "2030-04-15T14:20:00Z"},
    ],
)
def test_out_of_contract_input_is_rejected_before_any_call(
    arguments: dict[str, object],
) -> None:
    response, tool, client, server_kwargs = probe(arguments=arguments)

    assert response["status"] == "REJECTED"
    assert response["reason"] in {"ARG_OUT_OF_CONTRACT", "ARGS_INVALID"}
    assert response["mcp_call_id"] is None
    assert response["result"] is None
    assert response["reference"] is None
    assert response["citation"] is None
    assert response["trace_event"]["result_ref_id"] is None
    assert response["trace_event"]["citation_id"] is None
    assert tool.calls == []
    assert client.server_name is None
    assert server_kwargs == {}


@pytest.mark.parametrize(
    "tools,reason",
    [
        ([FakeTool([inline_row()]), FakeTool([inline_row()])], "DISCOVERY_REJECTED"),
        ([FakeTool([inline_row()], name="execute_sql")], "DISCOVERY_REJECTED"),
        ([FakeTool([inline_row()], args={"sql": "SELECT 1"})], "DISCOVERY_REJECTED"),
    ],
)
def test_discovery_accepts_only_the_single_closed_tool(
    tools: list[FakeTool], reason: str
) -> None:
    response, tool, _, _ = probe(tools=tools)
    assert response["reason"] == reason
    assert response["reference"] is None
    assert tool.calls == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"environment_id": "prod-eu1"},
        {"source_batch_id": "batch-other"},
        {"source_available_at_utc": "2030-04-15T14:21:00Z"},
        {"event_time_utc": "2030-04-15T14:31:00Z"},
        {"service_id": "payments-api"},
    ],
)
def test_returned_row_must_match_every_slice_pin(
    overrides: dict[str, object],
) -> None:
    response, _, _, _ = probe(rows=[inline_row(**overrides)])
    assert response["reason"] == "SLICE_MISMATCH"
    assert response["reference"] is None
    assert response["trace_event"]["citation_id"] is None


def test_two_rows_or_unparseable_result_are_rejected() -> None:
    two_rows, _, _, _ = probe(rows=[inline_row(), inline_row()])
    assert two_rows["reason"] == "ROW_COUNT_MISMATCH"

    class BrokenTool(FakeTool):
        async def ainvoke(self, arguments: dict[str, object]) -> str:
            self.calls.append(dict(arguments))
            return "not-json"

    response, _, _, _ = probe(tools=[BrokenTool([inline_row()])])
    assert response["reason"] == "RESULT_UNPARSEABLE"
    assert response["reference"] is None

    class ErrorResult:
        is_error = True
        content = '[{"error":"INLINE_ERROR"}]'

    class ErrorTool(FakeTool):
        async def ainvoke(self, arguments: dict[str, object]) -> object:
            self.calls.append(dict(arguments))
            return ErrorResult()

    error_response, _, _, _ = probe(tools=[ErrorTool([inline_row()])])
    assert error_response["reason"] == "TOOL_ERROR"
    assert error_response["citation"] is None


def test_join_ids_are_hard_but_reference_follows_the_row() -> None:
    first, _, _, _ = probe(run_id="run_one", call_id="call_one")
    second, _, _, _ = probe(run_id="run_two", call_id="call_two")
    assert first["reference"]["ref_id"] == second["reference"]["ref_id"]
    assert first["citation"]["citation_id"] == second["citation"]["citation_id"]
    assert first["trace_event"]["run_id"] == "run_one"
    assert second["trace_event"]["run_id"] == "run_two"
    assert first["trace_event"]["mcp_call_id"] == "call_one"
    assert second["trace_event"]["mcp_call_id"] == "call_two"

    changed, _, _, _ = probe(rows=[inline_row(evidence_id="alert-event-other")])
    assert changed["reference"]["ref_id"] != first["reference"]["ref_id"]
    assert changed["citation"]["citation_id"] != first["citation"]["citation_id"]


class ContentBlockTool(FakeTool):
    """Fake LangChain tool returning MCP content blocks instead of a bare dict."""

    def __init__(self, row: dict[str, object], *, direct: bool = False) -> None:
        super().__init__([row])
        self.direct = direct

    async def ainvoke(self, arguments: dict[str, object]) -> object:
        self.calls.append(dict(arguments))
        row = self.rows[0]
        columns = list(row)
        structured = {
            "is_truncated": False,
            "columns": columns,
            "rows": [[row[name] for name in columns]],
        }
        if self.direct:
            return [{"structuredContent": structured}]
        return [{"type": "text", "text": json.dumps(structured)}]


def test_content_block_text_json_rows_are_accepted_and_joined() -> None:
    row = inline_row(
        diagnostic_cutoff_utc="2030-04-15T14:20:00.000+0000",
        event_time_utc="2030-04-15T14:10:00.000+0000",
        source_available_at_utc="2030-04-15T14:10:00.000+0000",
    )
    tool = ContentBlockTool(row)
    response, tool, _, _ = probe(tools=[tool])

    assert response["status"] == "OK"
    assert response["row_count"] == 1
    assert tool.calls == [route.CLOSED_ARGUMENTS]
    assert response["result"]["evidence_id"] == "alert-event-inline"
    assert response["reference"]["ref_id"] == response["trace_event"]["result_ref_id"]
    assert response["citation"]["citation_id"] == response["trace_event"]["citation_id"]
    assert response["citation"]["ref_id"] == response["reference"]["ref_id"]
    assert "INLINE_PAYLOAD_MUST_NOT_LEAK" not in json.dumps(response)


def test_content_block_structured_content_rows_are_accepted() -> None:
    tool = ContentBlockTool(inline_row(), direct=True)
    response, tool, _, _ = probe(tools=[tool])

    assert response["status"] == "OK"
    assert response["row_count"] == 1
    assert tool.calls == [route.CLOSED_ARGUMENTS]
    assert response["trace_event"]["result_ref_id"] == response["reference"]["ref_id"]
    assert response["citation"]["citation_id"] == response["trace_event"]["citation_id"]


def test_content_block_parser_keeps_existing_guards() -> None:
    plain, _, _, _ = probe(rows=[inline_row()])
    assert plain["status"] == "OK"

    rejecting_tool = ContentBlockTool(inline_row())
    rejected, tool, _, _ = probe(
        tools=[rejecting_tool], arguments={"p_service_id": "payments-api"}
    )
    assert rejected["reason"] == "ARG_OUT_OF_CONTRACT"
    assert rejected["reference"] is None
    assert tool.calls == []

    accepted, _, _, _ = probe(tools=[ContentBlockTool(inline_row())])
    assert accepted["status"] == "OK"
    assert "INLINE_PAYLOAD_MUST_NOT_LEAK" not in json.dumps(accepted)


class RaisingTool(FakeTool):
    """Fake tool whose platform call fails with the given exception."""

    def __init__(self, error: Exception) -> None:
        super().__init__([inline_row()])
        self.error = error

    async def ainvoke(self, arguments: dict[str, object]) -> object:
        self.calls.append(dict(arguments))
        raise self.error


class ErrorResultTool(FakeTool):
    """Fake tool returning an MCP error result carrying the given text."""

    def __init__(self, text: str) -> None:
        super().__init__([inline_row()])
        self.text = text

    async def ainvoke(self, arguments: dict[str, object]) -> object:
        self.calls.append(dict(arguments))
        return {"isError": True, "content": [{"type": "text", "text": self.text}]}


def denied_probe(tool: FakeTool, *, env: dict[str, str] | None = None):
    """Run the negative entry point against fakes; arguments stay closed."""
    client = FakeClient([tool])
    factory_calls: list[object] = []

    def denied_factory() -> object:
        factory_calls.append(object())
        return object()

    response = route.run_denied_probe_request(
        {"arguments": {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}},
        env
        or {**ENV, route.DENIED_PRINCIPAL_SECRET_ENV: "inline-test-only"},
        denied_workspace_client_factory=denied_factory,
        server_factory=lambda **kwargs: FakeServer(),
        client_factory=lambda servers: client,
        run_id_factory=lambda: "run_fixed",
        call_id_factory=lambda: "call_fixed",
    )
    return response, factory_calls


def _assert_closed_rejection(response: dict[str, object], reason: str) -> None:
    assert response["status"] == "REJECTED"
    assert response["reason"] == reason
    assert response["result"] is None
    assert response["reference"] is None
    assert response["citation"] is None
    trace = response["trace_event"]
    assert trace["status"] == "REJECTED"
    assert trace["reason"] == reason
    assert trace["result_ref_id"] is None
    assert trace["citation_id"] is None


def test_denied_principal_platform_error_is_identified_and_closed() -> None:
    error = RuntimeError(
        "PERMISSION_DENIED: User does not have EXECUTE on function (hidden detail)"
    )
    tool = RaisingTool(error)
    response, factory_calls = denied_probe(tool)

    _assert_closed_rejection(response, "PERMISSION_DENIED")
    assert response["mcp_call_id"] == "call_fixed"
    assert response["trace_event"]["mcp_call_id"] == "call_fixed"
    assert tool.calls == [route.CLOSED_ARGUMENTS]
    assert len(factory_calls) == 1
    assert "hidden detail" not in json.dumps(response)


def test_denied_principal_error_result_is_identified_and_closed() -> None:
    tool = ErrorResultTool("PERMISSION_DENIED: principal may not execute (hidden)")
    response, _ = denied_probe(tool)

    _assert_closed_rejection(response, "PERMISSION_DENIED")
    assert response["mcp_call_id"] == "call_fixed"
    assert tool.calls == [route.CLOSED_ARGUMENTS]
    assert "hidden" not in json.dumps(response).replace("PERMISSION_DENIED", "")


def test_denied_entry_without_secret_never_falls_back_to_app_principal() -> None:
    tool = RaisingTool(RuntimeError("must not be called"))
    response, factory_calls = denied_probe(tool, env=dict(ENV))

    _assert_closed_rejection(response, "DENIED_PRINCIPAL_NOT_CONFIGURED")
    assert factory_calls == []
    assert tool.calls == []


def test_generic_tool_failure_is_not_relabeled_permission_denied() -> None:
    tool = RaisingTool(RuntimeError("transport exploded"))
    response, _, _, _ = probe(tools=[tool])

    _assert_closed_rejection(response, "TOOL_CALL_FAILED")
    assert response["mcp_call_id"] == "call_fixed"


def test_route_assertion_reports_denied_principal_configuration_state() -> None:
    assert route.route_assertion(ENV)["denied_principal_configured"] is False
    configured = {**ENV, route.DENIED_PRINCIPAL_SECRET_ENV: "inline-test-only"}
    assert route.route_assertion(configured)["denied_principal_configured"] is True


def test_http_entry_point_fails_closed_without_forwarding_body() -> None:
    rejected = route.run_probe_request(
        {"arguments": {"p_service_id": "payments-api"}}, ENV
    )
    assert rejected["status"] == "REJECTED"
    assert rejected["reference"] is None
    assert route.run_probe_request("not-an-object", ENV)["reason"] == "ARGS_INVALID"
    assert (
        route.run_probe_request({"arguments": ["SELECT 1"]}, ENV)["reason"]
        == "ARGS_INVALID"
    )


def test_probe_request_rejects_missing_arguments_field(monkeypatch) -> None:
    forwarded: list[object] = []

    def fake_run(arguments: object, *, env: object) -> dict[str, object]:
        forwarded.append(arguments)
        return {"status": "OK"}

    monkeypatch.setattr(route, "run_mcp_probe", fake_run)

    missing = route.run_probe_request({}, ENV)
    _assert_closed_rejection(missing, "ARGS_INVALID")
    assert missing["mcp_call_id"] is None
    assert forwarded == []

    present_empty = route.run_probe_request({"arguments": {}}, ENV)
    assert present_empty == {"status": "OK"}
    closed = {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}
    assert route.run_probe_request({"arguments": closed}, ENV) == {"status": "OK"}
    assert forwarded == [{}, closed]


def test_denied_probe_request_rejects_missing_arguments_field() -> None:
    tool = FakeTool([inline_row()])
    client = FakeClient([tool])
    factory_calls: list[object] = []

    def denied_factory() -> object:
        factory_calls.append(object())
        return object()

    def denied(body: object, env: dict[str, str]) -> dict[str, object]:
        return route.run_denied_probe_request(
            body,
            env,
            denied_workspace_client_factory=denied_factory,
            server_factory=lambda **kwargs: FakeServer(),
            client_factory=lambda servers: client,
            run_id_factory=lambda: "run_fixed",
            call_id_factory=lambda: "call_fixed",
        )

    missing = denied(
        {}, {**ENV, route.DENIED_PRINCIPAL_SECRET_ENV: "inline-test-only"}
    )
    _assert_closed_rejection(missing, "ARGS_INVALID")
    assert factory_calls == []
    assert tool.calls == []

    present_empty = denied({"arguments": {}}, dict(ENV))
    _assert_closed_rejection(present_empty, "DENIED_PRINCIPAL_NOT_CONFIGURED")
    assert factory_calls == []
    assert tool.calls == []


OTHER_CASE_ID = "incident-0123456789abcdef01234567"


def _case_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "case_id": route.PINNED_SLICE["incident_id"],
        "split": "holdout",
        "incident_id": route.PINNED_SLICE["incident_id"],
        "environment_id": "synthetic-production",
        "service_id": "checkout-api",
        "evidence_type": "ALERT_EVENT",
        "batch_id": route.PINNED_SLICE["source_batch_id"],
        "diagnostic_cutoff_utc": route.PINNED_SLICE["diagnostic_cutoff_utc"],
        "window_start_utc": route.PINNED_SLICE["event_time_start_utc"],
        "window_end_utc": route.PINNED_SLICE["event_time_end_exclusive_utc"],
        "default": True,
    }
    entry.update(overrides)
    return entry


def _case_env(*entries: dict[str, object]) -> dict[str, str]:
    return {**ENV, route.CASE_ALLOWLIST_ENV: json.dumps(list(entries))}


def test_default_case_pin_is_the_pinned_holdout_case() -> None:
    pin = route.resolve_case_pin(ENV)
    assert pin["case_id"] == route.PINNED_SLICE["incident_id"]
    assert pin["split"] == "holdout"
    assert pin["service_id"] == "checkout-api"
    assert "default" not in pin
    assert route.resolve_case_pin(ENV, pin["case_id"]) == pin


def test_case_resolution_rejects_unknown_and_former_dev_ids() -> None:
    assertion = route.route_assertion(ENV)
    assert assertion["default_case_id"] == route.PINNED_SLICE["incident_id"]
    assert [case["case_id"] for case in assertion["cases"]] == [
        route.PINNED_SLICE["incident_id"]
    ]
    assert assertion["cases"][0]["split"] == "holdout"
    for bad in (
        "incident-5241db878f60ca5dc457b525",
        "incident-unknown",
        "",
        "bad id",
        123,
        ["x"],
    ):
        with pytest.raises(route.RouteRejected) as raised:
            route.resolve_case_pin(ENV, bad)
        assert raised.value.reason == "CASE_NOT_ALLOWLISTED"


@pytest.mark.parametrize(
    "raw",
    [
        "not-json",
        "{}",
        "[]",
        json.dumps([{k: v for k, v in _case_entry().items() if k != "batch_id"}]),
        json.dumps([{**_case_entry(), "labels": []}]),
        json.dumps([_case_entry(split="dev")]),
        json.dumps(
            [
                _case_entry(
                    case_id="incident-5241db878f60ca5dc457b525",
                    incident_id="incident-5241db878f60ca5dc457b525",
                    split="dev",
                    batch_id="batch-53eee30947ff7e5efef6a515",
                )
            ]
        ),
        json.dumps([_case_entry(batch_id="batch-other0123456789abcdef")]),
        json.dumps([_case_entry(), _case_entry(case_id=OTHER_CASE_ID, incident_id=OTHER_CASE_ID, default=False)]),
        json.dumps([_case_entry(incident_id=OTHER_CASE_ID)]),
        json.dumps(
            [
                _case_entry(
                    window_start_utc="2030-04-15T14:30:00Z",
                    window_end_utc="2030-04-15T13:45:00Z",
                )
            ]
        ),
        json.dumps([_case_entry(default=False)]),
        json.dumps([_case_entry(), _case_entry(default=False)]),
        json.dumps(
            [
                _case_entry(
                    case_id=OTHER_CASE_ID, incident_id=OTHER_CASE_ID, default=True
                ),
                _case_entry(
                    case_id=OTHER_CASE_ID, incident_id=OTHER_CASE_ID, default=True
                ),
            ]
        ),
    ],
)
def test_invalid_case_allowlist_config_fails_closed(raw: str) -> None:
    env = {**ENV, route.CASE_ALLOWLIST_ENV: raw}
    with pytest.raises(route.RouteRejected) as raised:
        route.resolve_case_pin(env)
    assert raised.value.reason == "CASE_CONFIG_INVALID"
    assert route.route_assertion(env)["status"] == "REJECTED"


def test_validate_arguments_uses_the_resolved_case_pin() -> None:
    pin = _case_entry(service_id="payments-api")
    pin.pop("default")
    assert route.validate_arguments({"p_service_id": "payments-api"}, pin) == {
        "p_service_id": "payments-api"
    }
    with pytest.raises(route.RouteRejected) as raised:
        route.validate_arguments({"p_service_id": "checkout-api"}, pin)
    assert raised.value.reason == "ARG_OUT_OF_CONTRACT"
    with pytest.raises(route.RouteRejected) as raised:
        route.validate_arguments({}, {"service_id": "payments-api"})
    assert raised.value.reason == "CASE_PIN_MISMATCH"


def test_probe_with_resolved_case_pin_accepts_matching_row() -> None:
    pin = route.resolve_case_pin(ENV)
    response, tool, _, _ = probe(case_pin=pin)
    assert response["status"] == "OK"
    assert response["result"]["source_batch_id"] == route.PINNED_SLICE["source_batch_id"]
    assert response["route"]["function_fqn"] == route.FUNCTION_FQN
    assert response["trace_event"]["tool"] == route.FUNCTION_NAME
    assert tool.calls == [
        {"p_evidence_type": "ALERT_EVENT", "p_service_id": "checkout-api"}
    ]


def test_probe_with_moved_case_pin_is_rejected_before_the_tool() -> None:
    pin = {
        **route.resolve_case_pin(ENV),
        "batch_id": "batch-other0123456789abcdef",
        "diagnostic_cutoff_utc": "2030-04-15T14:25:00Z",
    }
    matching = inline_row(
        source_batch_id="batch-other0123456789abcdef",
        diagnostic_cutoff_utc="2030-04-15T14:25:00Z",
    )
    response, tool, _, server_kwargs = probe(rows=[matching], case_pin=pin)
    assert response["status"] == "REJECTED"
    assert response["reason"] == "CASE_PIN_MISMATCH"
    assert response["reference"] is None
    assert response["citation"] is None
    assert tool.calls == []
    assert server_kwargs == {}


def test_missing_or_wrong_deployment_env_fails_before_discovery_and_tool() -> None:
    bad_envs = [
        ({k: v for k, v in ENV.items() if k != route.CASE_ALLOWLIST_ENV}, "CASE_CONFIG_INVALID"),
        ({**ENV, route.CASE_ALLOWLIST_ENV: ""}, "CASE_CONFIG_INVALID"),
        (
            _case_env(
                _case_entry(
                    case_id="incident-5241db878f60ca5dc457b525",
                    incident_id="incident-5241db878f60ca5dc457b525",
                    split="dev",
                    batch_id="batch-53eee30947ff7e5efef6a515",
                )
            ),
            "CASE_CONFIG_INVALID",
        ),
        ({k: v for k, v in ENV.items() if k != "APP_MCP_FUNCTION_ID"}, "PIN_MISMATCH"),
        ({**ENV, "APP_MCP_FUNCTION_ID": "ai_incident_commander.gold_layer.read_incident_timeline_v1"}, "PIN_MISMATCH"),
        ({k: v for k, v in ENV.items() if k != "APP_MCP_EXECUTION_MODE"}, "PIN_MISMATCH"),
        ({**ENV, "APP_MCP_EXECUTION_MODE": "INVOKER"}, "PIN_MISMATCH"),
    ]
    for env, reason in bad_envs:
        response, tool, _, server_kwargs = probe(env=env)
        assert response["status"] == "REJECTED"
        assert response["reason"] == reason
        assert response["reference"] is None
        assert response["citation"] is None
        assert tool.calls == []
        assert server_kwargs == {}

    factory_calls: list[object] = []

    def workspace_factory() -> object:
        factory_calls.append(object())
        return object()

    with pytest.raises(route.RouteRejected) as raised:
        route.discover_tool(
            {k: v for k, v in ENV.items() if k != route.CASE_ALLOWLIST_ENV},
            workspace_client_factory=workspace_factory,
        )
    assert raised.value.reason == "CASE_CONFIG_INVALID"
    assert factory_calls == []
