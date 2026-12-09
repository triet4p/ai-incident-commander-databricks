"""Checks for the thin notebook entry point and its body-free turn summary.

The notebook source is inspected as text: cells, markers and imports are
checked without executing a notebook or touching Databricks. Investigation
turns use an inline scripted model and fixture sources only.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace

import pytest

from incident_investigation import (
    MLFLOW_AVAILABLE,
    ContextMode,
    EntrypointRejected,
    InvestigationEntrypoint,
    InvestigationResponsesAgent,
    ModelRequest,
    ModelStepResult,
    NotebookConfig,
    ProbeProofContract,
    ProbeProofTracker,
    ProposedToolCall,
    RunBudget,
    StopStatus,
    TraceBridgeConfig,
    build_probe_exit_result,
    build_proof_projection,
    redact_span,
)

from incident_investigation import FixtureTimelineSource
from incident_investigation.evidence import SnapshotState
from incident_investigation.probe_proof import (
    ProbeScopeNotPublished,
    _matches_expected_arguments,
    require_published_probe_snapshot,
)

from incident_investigation.timeline_tool import TimelineReadConfig
from incident_investigation.opencode_go_adapter import (
    OpenCodeGoChatAdapter,
    TransportResponse,
)
from incident_investigation.retrieval_tool import SearchReadConfig
from incident_investigation.safe_trace import ExportPermit, InMemoryTraceSink
from incident_investigation.tool_loop import ModelStepFailed
from tests._investigation_fixtures import (
    SENTINEL,
    ScriptedModel,
    bad_citation_answer,
    cited_answer,
    config_values,
    dispatcher,
    gold_row,
    propose,
    scope,
)

NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "agent_investigation.py"


def _config(**changes: object) -> NotebookConfig:
    values = config_values(**changes)
    probe = values.pop("probe_enabled", True)
    return NotebookConfig(  # type: ignore[arg-type]
        strategy=ContextMode.ON_DEMAND, probe_enabled=probe, **values
    )


def _entrypoint(
    config: NotebookConfig,
    model: ScriptedModel,
    proof_tracker: ProbeProofTracker | None = None,
    timeline_rows: Sequence[Mapping[str, object]] | None = None,
    expected_snapshot_sha256: str | None = None,
) -> InvestigationEntrypoint:
    return InvestigationEntrypoint(
        config=config,
        dispatcher=dispatcher(
            current_scope=config.scope,
            max_tool_calls=config.budget.max_session_tool_calls,
            timeline_rows=timeline_rows,
            timeline_config=(
                TimelineReadConfig(
                    expected_snapshot_sha256=expected_snapshot_sha256
                )
                if expected_snapshot_sha256 is not None
                else None
            ),
        ),
        model=model,
        proof_tracker=proof_tracker,
    )


def test_notebook_has_databricks_markers_and_explicit_cell_types() -> None:
    source = NOTEBOOK.read_text(encoding="utf-8")
    lines = source.splitlines()
    assert lines[0] == "# Databricks notebook source"
    assert lines[1].startswith("# MAGIC %md")
    cells = [line for line in lines if line == "# COMMAND ----------"]
    assert len(cells) >= 7
    assert 'dbutils.widgets.text("run_probe", "false"' in source
    assert "ResponsesAgent" in source
    assert "dbutils.secrets.get(scope=config.secret_scope, key=config.secret_key)" in (
        source
    )
    for forbidden in (
        "requests",
        "urllib",
        "os.environ",
        ".env",
        "autolog",
        "dbutils.notebook.run",
        "native_retrieval=True",
    ):
        assert forbidden not in source, forbidden

    assert '"budget_profile", "probe"' in source
    assert '"max_session_tool_calls", "48"' in source
    assert "RunBudget.from_widget_values" in source


def test_notebook_imports_are_available_and_mlflow_is_optional() -> None:
    from incident_investigation import InvestigationScope, NotebookRetrievalSource

    assert InvestigationScope is not None
    assert NotebookRetrievalSource is not None
    # MLflow is optional at import time; construction fails closed without it.
    assert isinstance(MLFLOW_AVAILABLE, bool)


def test_entrypoint_fails_closed_before_a_model_turn() -> None:
    config = _config(probe_enabled=False)
    entrypoint = _entrypoint(config, ScriptedModel([]))
    with pytest.raises(EntrypointRejected) as caught:
        entrypoint.ask("What can be observed?")
    assert caught.value.code == "PROBE_DISABLED"

    with pytest.raises(EntrypointRejected) as caught:
        _config(secret_key="")
    assert caught.value.code == "CONFIG_TOKEN_INVALID"


def test_entrypoint_rejects_native_branch_and_alien_dispatcher() -> None:
    with pytest.raises(EntrypointRejected) as caught:
        _config(scope=scope(native_retrieval=True))
    assert caught.value.code == "NATIVE_NOT_APPROVED"

    config = _config()
    with pytest.raises(EntrypointRejected) as caught:
        InvestigationEntrypoint(
            config=config,
            dispatcher=dispatcher(current_scope=scope(investigation_id="other")),
            model=ScriptedModel([]),
        )
    assert caught.value.code == "SCOPE_MISMATCH"


def test_one_turn_links_call_and_citation_without_claim_text() -> None:
    config = _config()
    model = ScriptedModel([propose(), cited_answer()])
    entrypoint = _entrypoint(config, model)
    question = f"{SENTINEL} What can be observed?"
    turn = entrypoint.ask(question)
    summary = entrypoint.summary(turn)

    assert turn.run.stop is StopStatus.COMPLETED
    assert summary.stop == "COMPLETED"
    assert summary.citation_passed is True
    assert len(summary.granted_citations) == 1
    assert summary.gap_count == 1
    assert len(summary.call_ids) == 1
    assert summary.call_ids[0].startswith("call-")
    assert summary.protocol_call_ids == ("scripted-call-1",)
    rendered = json.dumps(summary.mapping())
    assert SENTINEL not in rendered
    assert "alert state" not in rendered
    assert question not in rendered

    trace = entrypoint.project_trace()
    assert trace.scope_sha256 == config.scope.scope_sha256
    assert SENTINEL not in trace.to_json()
    assert json.loads(trace.to_json())["usage"] == {}


def test_bad_citation_and_small_payload_stop_without_citations() -> None:
    rejected = _entrypoint(_config(), ScriptedModel([propose(), bad_citation_answer()]))
    bad_summary = rejected.summary(rejected.ask("What can be observed?"))
    assert bad_summary.stop == "CITATION_REJECTED"
    assert bad_summary.citation_passed is False
    assert bad_summary.claim_count == 0
    assert "uncited fact" not in json.dumps(bad_summary.mapping())

    tiny = _config(budget=RunBudget(max_payload_bytes=32))
    blocked = _entrypoint(tiny, ScriptedModel([propose()]))
    small_summary = blocked.summary(blocked.ask("What can be observed?"))
    assert small_summary.stop == "BUDGET_EXHAUSTED"
    assert small_summary.detail == "PAYLOAD_LIMIT"
    assert small_summary.granted_citations == ()


def test_follow_up_accepts_only_this_sessions_evidence() -> None:
    entrypoint = _entrypoint(
        _config(), ScriptedModel([propose(), cited_answer(), propose(), cited_answer()])
    )
    turn = entrypoint.ask("What can be observed?")
    citation = entrypoint.summary(turn).granted_citations[0]
    follow_up = entrypoint.follow_up("Does the same cutoff hold?", reuse=(citation,))
    assert follow_up.reused_call_ids == frozenset(turn.run.delivered_call_ids)
    with pytest.raises(ValueError):
        entrypoint.follow_up(" alien ", reuse=("cit1_" + "f" * 64,))


def test_custom_budget_values_are_validated_and_selectable() -> None:
    values = {
        "max_rounds": "12",
        "max_tool_calls": "24",
        "max_session_tool_calls": "48",
        "max_payload_bytes": "262144",
        "wall_clock_timeout_s": "300",
        "model_request_timeout_s": "20",
    }
    custom = RunBudget.from_widget_values(values, profile="custom")
    assert custom.max_rounds == 12
    assert custom.max_tool_calls == 24
    assert custom.max_session_tool_calls == 48
    assert custom.max_payload_bytes == 262144
    assert custom.wall_clock_timeout_s == 300
    assert custom.model_request_timeout_s == 20

    probe = RunBudget.from_widget_values(values, profile="probe")
    assert (probe.max_rounds, probe.max_tool_calls) == (2, 2)
    assert probe.max_session_tool_calls == 4
    assert probe.wall_clock_timeout_s == 30


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_rounds", "0"),
        ("max_tool_calls", "257"),
        ("max_session_tool_calls", "23"),
        ("max_payload_bytes", "1048577"),
        ("wall_clock_timeout_s", "nan"),
        ("model_request_timeout_s", "301"),
    ],
)
def test_custom_budget_rejects_invalid_or_unsafe_values(field: str, value: str) -> None:
    settings = {
        "max_rounds": "12",
        "max_tool_calls": "24",
        "max_session_tool_calls": "48",
        "max_payload_bytes": "262144",
        "wall_clock_timeout_s": "300",
        "model_request_timeout_s": "20",
    }
    settings[field] = value
    with pytest.raises(ValueError):
        RunBudget.from_widget_values(settings, profile="custom")


def test_multiple_tool_rounds_and_follow_up_share_configured_session_cap() -> None:
    budget = RunBudget(
        max_rounds=3,
        max_tool_calls=2,
        max_session_tool_calls=4,
    )
    config = _config(budget=budget)

    def call(call_id: str) -> Callable[[ModelRequest], ModelStepResult]:
        return lambda _request: ModelStepResult(
            tool_calls=(ProposedToolCall("read_incident_timeline", {}, call_id),)
        )

    model = ScriptedModel(
        [
            call("round-one-a"),
            call("round-one-b"),
            cited_answer(),
            call("round-two-a"),
            call("round-two-b"),
            cited_answer(),
        ]
    )
    active_dispatcher = dispatcher(
        current_scope=config.scope,
        max_tool_calls=budget.max_session_tool_calls,
    )
    entrypoint = InvestigationEntrypoint(
        config=config, dispatcher=active_dispatcher, model=model
    )
    first = entrypoint.ask("What can be observed?")
    second = entrypoint.follow_up("Does the same cutoff hold?")

    assert first.run.stop is second.run.stop is StopStatus.COMPLETED
    assert (first.run.rounds, first.run.calls) == (3, 2)
    assert (second.run.rounds, second.run.calls) == (3, 2)
    assert len(active_dispatcher.history) == 4




def test_notebook_trace_permit_requires_the_approved_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from incident_investigation import trace_bridge

    sink_id = "mlflow-experiment:3151670112221752"
    config = _config(trace_sink_id=sink_id, trace_export_approved=True)
    monkeypatch.setattr(trace_bridge, "_READY_EXPORT_SINK_ID", None)
    assert config.export_permit() is None
    monkeypatch.setattr(trace_bridge, "_READY_EXPORT_SINK_ID", sink_id)
    assert config.export_permit() is not None

    with pytest.raises(EntrypointRejected) as caught:
        _config(
            trace_sink_id="mlflow-experiment:3151670112221753",
            trace_export_approved=True,
        )
    assert caught.value.args == ("TRACE_SINK_NOT_APPROVED",)
def test_export_stays_disabled_and_span_redaction_is_client_side() -> None:
    config = _config()
    assert config.export_permit() is None
    assert TraceBridgeConfig().permit() is None
    assert TraceBridgeConfig(
        enabled=True,
        sink_id="approved-sink",
        autolog_disabled=True,
        raw_dump_disabled=True,
    ).permit() == ExportPermit(
        sink_id="approved-sink",
        runtime_approved=True,
        sdk_autolog_disabled=True,
        debug_raw_dump_disabled=True,
    )

    class RawSpan:
        def __init__(self) -> None:
            self._attributes = {"mlflow.spanInputs": SENTINEL, "other": SENTINEL}
            self._events = [SimpleNamespace(attributes={"exception": SENTINEL})]
            self._links = [SimpleNamespace(attributes={"private": SENTINEL})]
            self._status = SimpleNamespace(
                status_code=SimpleNamespace(name="ERROR"),
                description=SENTINEL,
            )
            self.name = SENTINEL

        @property
        def status(self) -> object:
            return self._status

        def update_name(self, name: str) -> None:
            self.name = name

    class FakeSpan:
        _trace_id = "sdk-context-trace-id"

        def __init__(self) -> None:
            self._span = RawSpan()
            self._attachments = {"attachment": SENTINEL}
            self._links = [SimpleNamespace(attributes={"custom": SENTINEL})]
            self.inputs: object = SENTINEL
            self.outputs: object = SENTINEL

        def set_inputs(self, value: object) -> None:
            self.inputs = value
            self._span._attributes["mlflow.spanInputs"] = value

        def set_outputs(self, value: object) -> None:
            self.outputs = value
            self._span._attributes["mlflow.spanOutputs"] = value

        def set_attribute(self, key: str, value: str) -> None:
            self._span._attributes[key] = value

    span = FakeSpan()
    redact_span(span)
    assert span.inputs == "[REDACTED]"
    assert span.outputs == "[REDACTED]"
    assert span._span._attributes == {
        "mlflow.traceRequestId": "sdk-context-trace-id",
        "mlflow.spanInputs": "[REDACTED]",
        "mlflow.spanOutputs": "[REDACTED]",
    }
    assert span._span._events == []
    assert span._span._links == []
    assert span._attachments == {}
    assert span._links == []
    assert span._span.name == "filtered_span"
    assert span._span.status.description == "TRACE_ERROR"

def test_responses_agent_class_is_importable_without_a_model_call() -> None:
    assert InvestigationResponsesAgent is not None
    assert SearchReadConfig is not None
    assert InMemoryTraceSink is not None


class _NotebookStub:
    """Capture the exact value the notebook passes to the Jobs API."""

    def __init__(self) -> None:
        self.result: str | None = None

    def exit(self, value: str) -> None:
        self.result = value


class _DbutilsStub:
    def __init__(self) -> None:
        self.notebook = _NotebookStub()


def _cell_with(marker: str) -> str:
    cells = NOTEBOOK.read_text(encoding="utf-8").split("# COMMAND ----------")
    matches = [cell for cell in cells if marker in cell]
    assert len(matches) == 1, marker
    return matches[0]


def _guard_snippet() -> str:
    """Take the guard block verbatim from the notebook, without its setup cell."""
    lines = NOTEBOOK.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if line.strip() == "blocked = None")
    end = next(
        i
        for i, line in enumerate(lines[start:], start)
        if 'dbutils.notebook.exit(json.dumps({"stop": "BLOCKED"' in line
    )
    return "\n".join(lines[start : end + 1])


class _ResponseTransport:
    def __init__(self, response: TransportResponse) -> None:
        self.response = response

    def post(self, **_kwargs: object) -> TransportResponse:
        return self.response


def test_probe_result_separates_truncated_exchange_from_completed_steps() -> None:
    secret = "PRIVATE_RESPONSE_SENTINEL"
    adapter = OpenCodeGoChatAdapter(
        credential=lambda: "synthetic-secret",
        transport=_ResponseTransport(
            TransportResponse(
                status_code=200,
                body={
                    "choices": [
                        {
                            "message": {"content": f"response {secret}"},
                            "finish_reason": "length",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 13,
                        "completion_tokens": 1024,
                        "total_tokens": 1037,
                        "cost": 5.0,
                    },
                },
            )
        ),  # type: ignore[arg-type]
        session_id="ses_truncated",
    )
    entrypoint = _entrypoint(_config(), adapter)  # type: ignore[arg-type]
    turn = entrypoint.ask("What can be observed?")
    payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )
    provider = payload["provider"]
    assert isinstance(provider, dict)

    assert turn.run.stop is StopStatus.ERROR
    assert turn.run.detail == "OUTPUT_TRUNCATED"
    assert turn.run.rounds == provider["steps_completed"] == 0
    assert provider["response_observed"] is False
    assert provider["usage"] == {}
    assert provider["failed_exchange"] == {
        "finish_reason_class": "LENGTH",
        "usage": {
            "input_tokens": 13,
            "output_tokens": 1024,
            "total_tokens": 1037,
        },
    }
    assert secret not in json.dumps(payload)



def test_probe_exit_projects_failed_answer_subtype_without_raw_response() -> None:
    secret = "PRIVATE_ANSWER_SENTINEL"
    content = json.dumps(
        {
            "observed": [{"text": " "}],
            "unrecognized": secret,
        }
    )
    adapter = OpenCodeGoChatAdapter(
        credential=lambda: "synthetic-secret",
        transport=_ResponseTransport(
            TransportResponse(
                status_code=200,
                body={
                    "choices": [
                        {
                            "message": {"content": content},
                            "finish_reason": "stop",
                        }
                    ]
                },
            )
        ),  # type: ignore[arg-type]
        session_id="ses_invalid_answer",
    )
    entrypoint = _entrypoint(_config(), adapter)  # type: ignore[arg-type]

    turn = entrypoint.ask("What can be observed?")
    trace = entrypoint.project_trace()
    payload = build_probe_exit_result(entrypoint=entrypoint, trace=trace)

    assert turn.run.stop is StopStatus.ERROR
    assert turn.run.detail == "INVALID_ANSWER"
    assert payload["provider"]["answer_validation"] == {
        "rejection_subtype": "CLAIM_TEXT_INVALID",
        "finish_reason_class": "STOP",
        "content_json_type": "OBJECT",
    }
    assert "answer_validation" not in trace.to_json()
    assert secret not in trace.to_json()
    assert secret not in json.dumps(payload)

def test_notebook_exit_cell_returns_actual_sanitized_probe_result() -> None:
    config = _config()
    entrypoint = _entrypoint(config, ScriptedModel([propose(), cited_answer()]))
    question = f"{SENTINEL} What can be observed?"
    turn = entrypoint.ask(question)
    dbutils = _DbutilsStub()

    exec(  # noqa: S102 - run the notebook's own exit cell against a stub
        _cell_with("dbutils.notebook.exit(json.dumps(probe_exit"),
        {
            "json": json,
            "build_probe_exit_result": build_probe_exit_result,
            "entrypoint": entrypoint,
            "dbutils": dbutils,
        },
    )

    assert dbutils.notebook.result is not None
    payload = json.loads(dbutils.notebook.result)
    assert payload["schema_version"] == "investigation-probe-result/v1"
    assert payload["probe_executed"] is True
    assert payload["stop"]["status"] == "COMPLETED"
    assert payload["stop"]["detail"] == "COMPLETED"
    assert payload["provider"]["adapter_config_id"] == config.model_adapter_config_id
    assert payload["provider"]["steps_completed"] == turn.run.rounds == 2
    assert payload["provider"]["response_observed"] is True
    assert payload["tool"]["calls"][0]["call_id"].startswith("call-")
    assert payload["tool"]["calls"][0]["tool"]["name"] == "read_incident_timeline"
    call_id = payload["tool"]["calls"][0]["call_id"]
    result = payload["result"]["by_call_id"][call_id]
    assert result["status"] == "HIT"
    assert result["delivered"] is True
    assert result["gated_in"] is True
    assert result["envelope_sha256"].startswith("env1_")
    assert len(result["envelope_sha256"]) > 64
    summary = entrypoint.summary(turn)
    assert payload["answer"] == {
        "published": True,
        "claim_count": summary.claim_count,
        "gap_count": summary.gap_count,
        "citation_passed": summary.citation_passed,
        "granted_citations": list(summary.granted_citations),
    }
    assert payload["trace"]["turn_count"] == 1
    assert payload["proof"]["valid_expected_args"] == "UNKNOWN"
    assert payload["proof"]["synthetic_value_match"] == "UNKNOWN"
    assert payload["proof"]["runtime_identity"] == "UNKNOWN"
    assert (
        payload["proof"]["runtime_identity_reason"]
        == "COMPARISON_SOURCE_NOT_AUTHORIZED"
    )
    assert set(payload["proof"]["dependencies"]) == {"pydantic", "mlflow"}
    assert payload["trace"]["state"] == "PROJECTED_ONLY_EXPORT_DISABLED"
    assert payload["job_success_meaning"] == (
        "NOTEBOOK_COMPLETED_ONLY_NOT_TOOL_OR_MODEL_PROOF"
    )
    for forbidden in (
        SENTINEL,
        question,
        "alert state = FIRING",
        "Authorization",
        "Bearer",
        config.secret_scope,
        config.secret_key,
    ):
        assert forbidden not in dbutils.notebook.result, forbidden


def test_notebook_blocked_exit_cell_only_returns_fixed_labels() -> None:
    snippet = _guard_snippet()
    for reason in (
        "MLFLOW_UNAVAILABLE",
        "SECRET_REF_MISSING",
        "ADAPTER_CONFIG_MISSING",
    ):
        dbutils = _DbutilsStub()
        exec(  # noqa: S102 - run the notebook's own guard against a stub
            snippet,
            {
                "json": json,
                "prove_public_read": False,
                "demo_synthetic_observation": False,
                "dbutils": dbutils,
                "MLFLOW_AVAILABLE": reason != "MLFLOW_UNAVAILABLE",
                "config": SimpleNamespace(
                    probe_enabled=True,
                    secret_scope="approved-scope",
                    secret_key="unset-key"
                    if reason == "SECRET_REF_MISSING"
                    else "approved-key",
                    model_adapter_config_id="adapter-unselected"
                    if reason == "ADAPTER_CONFIG_MISSING"
                    else "adapter-demo-01",
                ),
            },
        )
        assert json.loads(dbutils.notebook.result or "") == {
            "stop": "BLOCKED",
            "reason": reason,
        }

    dbutils = _DbutilsStub()
    exec(  # noqa: S102 - run the notebook's own guard against a stub
        snippet,
        {
            "json": json,
            "prove_public_read": False,
            "demo_synthetic_observation": False,
            "dbutils": dbutils,
            "MLFLOW_AVAILABLE": True,
            "config": SimpleNamespace(probe_enabled=False),
        },
    )
    assert dbutils.notebook.result is None


def test_probe_result_without_probe_never_fabricates_tool_or_answer() -> None:
    entrypoint = _entrypoint(_config(probe_enabled=False), ScriptedModel([]))
    payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )

    assert payload["probe_executed"] is False
    assert payload["stop"]["status"] == "PROBE_NOT_RUN"
    assert payload["stop"]["detail"] == ""
    assert payload["provider"]["response_observed"] is False
    assert payload["provider"]["steps_completed"] == 0
    assert payload["provider"]["usage"] == {}
    assert payload["tool"]["calls"] == []
    assert payload["result"]["by_call_id"] == {}
    assert payload["answer"] == {
        "published": False,
        "claim_count": 0,
        "gap_count": 0,
        "citation_passed": False,
        "granted_citations": [],
    }
    assert payload["trace"]["turn_count"] == 0


def test_probe_result_reports_provider_failure_without_invented_result() -> None:
    class FailingModel:
        def __init__(self) -> None:
            self.calls = 0

        def next_step(self, request: object) -> object:
            self.calls += 1
            raise ModelStepFailed("REQUEST_REJECTED", diagnostic="HTTP_400/UNLISTED")

    model = FailingModel()
    entrypoint = _entrypoint(_config(), model)  # type: ignore[arg-type]
    entrypoint.ask("What can be observed?")
    payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )

    assert model.calls == 1
    assert payload["stop"]["status"] == "ERROR"
    assert payload["stop"]["detail"] == "REQUEST_REJECTED"
    assert payload["provider"]["steps_completed"] == 0
    assert payload["provider"]["response_observed"] is False
    assert payload["provider"]["rejection_class"] == "HTTP_400/UNLISTED"
    assert payload["tool"]["calls"] == []
    assert payload["result"]["by_call_id"] == {}
    assert payload["answer"]["published"] is False


def test_probe_result_filters_injected_sensitive_values() -> None:
    clean = _entrypoint(_config(), ScriptedModel([propose(), cited_answer()]))
    clean.ask("What can be observed?")
    trace = clean.project_trace()

    paired = SimpleNamespace(
        call_id=SENTINEL,
        protocol_call_id="proto-1",
        tool_name="read_incident_timeline",
        round_index=0,
        status="HIT",
        reason_codes=(SENTINEL, "TIMEOUT"),
        envelope_sha256=SENTINEL,
        evidence_keys=("doc-1",),
        source_calls=1,
        payload_bytes=42,
        gated_in=True,
    )
    run = SimpleNamespace(
        stop=SENTINEL,
        detail=f"Bearer {SENTINEL}",
        reason_codes=(SENTINEL, "TIMEOUT"),
        rounds=1,
        delivered_call_ids=frozenset(),
        paired_results=(paired,),
        answer=None,
        citation_check=None,
        provider_diagnostic=f"Bearer {SENTINEL}",
    )
    entrypoint = SimpleNamespace(
        config=SimpleNamespace(
            run_id=SENTINEL,
            model_adapter_config_id="opencode-go-" + SENTINEL,
            scope=SimpleNamespace(scope_sha256=SENTINEL),
            export_permit=lambda: None,
        ),
        session=SimpleNamespace(turns=(SimpleNamespace(index=0, run=run),)),
        usage={"input_tokens": 7, "secret": SENTINEL, "total_tokens": True},
    )

    payload = build_probe_exit_result(
        entrypoint=entrypoint,  # type: ignore[arg-type]
        trace=trace,
    )
    rendered = json.dumps(payload)
    for forbidden in (SENTINEL, "Bearer", "Authorization", "secret", "GROUND_TRUTH"):
        assert forbidden not in rendered, forbidden
    assert payload["run_id"] == ""
    assert payload["scope_sha256"] == ""
    assert payload["provider"]["adapter_config_id"] == ""
    assert payload["provider"]["rejection_class"] == ""
    assert payload["stop"]["status"] == "UNCLASSIFIED"
    assert payload["stop"]["detail"] == "UNCLASSIFIED"
    assert payload["stop"]["reason_codes"] == ["TIMEOUT"]
    assert payload["tool"]["calls"] == []
    assert payload["result"]["by_call_id"] == {}
    assert payload["answer"]["published"] is False


def test_probe_proof_tracks_published_non_neutral_scope_privately() -> None:
    service_id = "payments-db"
    proof_scope = scope(affected_service_id=service_id)
    rows = (gold_row(service_id=service_id),)
    snapshot_source = FixtureTimelineSource(rows)
    proof_snapshot_sha256 = require_published_probe_snapshot(
        proof_scope, snapshot_source
    )
    contract = ProbeProofContract(
        expected_tool_name="read_incident_timeline",
        expected_arguments={
            "evidence_types": ["ALERT_EVENT"],
            "service_ids": [service_id],
            "page_size": 1,
        },
    )
    tracker = ProbeProofTracker(contract)
    tracker.observe_scope_verified(proof_snapshot_sha256)
    proposal = ProposedToolCall(
        "read_incident_timeline",
        {
            "evidence_types": ["ALERT_EVENT"],
            "service_ids": [service_id],
            "page_size": 1,
        },
        "public-proof-call",
    )
    entrypoint = _entrypoint(
        _config(scope=proof_scope),
        ScriptedModel(
            [
                lambda _request: ModelStepResult(tool_calls=(proposal,)),
                cited_answer(),
            ]
        ),
        proof_tracker=tracker,
        timeline_rows=rows,
        expected_snapshot_sha256=proof_snapshot_sha256,
    )
    turn = entrypoint.ask("Read one public alert and report its observed summary.")
    payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )
    assert turn.run.stop is StopStatus.COMPLETED
    assert payload["proof"]["valid_expected_args"] == "MATCH"
    assert payload["proof"]["synthetic_value_match"] == "MATCH"
    assert payload["proof"]["published_scope"] == "MATCH"
    assert payload["proof"]["runtime_identity"] == "UNKNOWN"
    assert (
        payload["proof"]["runtime_identity_reason"]
        == "COMPARISON_SOURCE_NOT_AUTHORIZED"
    )
    rendered = json.dumps(payload["proof"])
    for private_value in (
        "state = FIRING",
        service_id,
        "public-proof-call",
        proof_snapshot_sha256,
    ):
        assert private_value not in rendered
    assert set(payload["proof"]["dependencies"]) == {"pydantic", "mlflow"}
    assert all(
        isinstance(value["imported"], bool)
        and isinstance(value["installed_version"], str)
        for value in payload["proof"]["dependencies"].values()
    )

def test_probe_scope_requires_a_nonempty_published_snapshot() -> None:
    published_source = FixtureTimelineSource((gold_row(),))
    snapshot_sha256 = require_published_probe_snapshot(scope(), published_source)
    assert snapshot_sha256
    assert published_source.snapshot_calls == 1

    private_incident = "PRIVATE_SCOPE_SENTINEL"
    for state in (SnapshotState.NOT_PUBLISHED, SnapshotState.PUBLISHED):
        source = FixtureTimelineSource((), state=state)
        with pytest.raises(ProbeScopeNotPublished) as caught:
            require_published_probe_snapshot(scope(incident_id=private_incident), source)
        assert caught.value.code == "PROOF_REQUIRES_PUBLISHED_SCOPE"
        assert private_incident not in str(caught.value)
        assert source.snapshot_calls == 1


def test_probe_argument_proof_reports_safe_key_and_type_differences() -> None:
    expected = {
        "evidence_types": ("ALERT_EVENT",),
        "service_ids": ("checkout-api",),
        "page_size": 1,
    }
    actual = {
        "evidence_types": ["ALERT_EVENT"],
        "service_ids": ["PRIVATE_SCOPE_SENTINEL"],
        "page_size": True,
        "private_argument_name": "PRIVATE_VALUE_SENTINEL",
    }
    assert not _matches_expected_arguments(actual, expected)

    tracker = ProbeProofTracker(
        ProbeProofContract(
            "read_incident_timeline",
            {
                "evidence_types": ["ALERT_EVENT"],
                "service_ids": ["checkout-api"],
                "page_size": 1,
            },
        )
    )
    tracker.observe_call(
        SimpleNamespace(tool_name="read_incident_timeline", arguments=actual),
        SimpleNamespace(
            tool_name="read_incident_timeline",
            gated_in=False,
        ),
        (),
        delivered=False,
    )
    projection = tracker.projection()
    diagnostics = projection["argument_checks"]
    assert projection["valid_expected_args"] == "MISMATCH"
    assert diagnostics["service_ids"] == {
        "expected_type": "array[string]",
        "actual_type": "array[string]",
        "state": "VALUE_MISMATCH",
    }
    assert diagnostics["page_size"] == {
        "expected_type": "integer",
        "actual_type": "boolean",
        "state": "TYPE_MISMATCH",
    }
    assert diagnostics["unexpected_keys"] == "PRESENT"
    assert diagnostics["gated_in"] == "MISMATCH"
    rendered = json.dumps(projection)
    assert "PRIVATE_SCOPE_SENTINEL" not in rendered
    assert "PRIVATE_VALUE_SENTINEL" not in rendered
    assert "private_argument_name" not in rendered


def test_probe_proof_keeps_negative_and_unobserved_checks_distinct() -> None:
    contract = ProbeProofContract(
        expected_tool_name="read_incident_timeline",
        expected_arguments={
            "evidence_types": ["ALERT_EVENT"],
            "service_ids": ["checkout-api"],
            "page_size": 1,
        },
    )
    wrong = ProposedToolCall(
        "read_incident_timeline",
        {
            "evidence_types": ["ALERT_EVENT"],
            "service_ids": ["checkout-api"],
            "page_size": 2,
        },
        "wrong-but-valid-call",
    )
    tracker = ProbeProofTracker(contract)
    entrypoint = _entrypoint(
        _config(),
        ScriptedModel(
            [
                lambda _request: ModelStepResult(tool_calls=(wrong,)),
                cited_answer(),
            ]
        ),
        proof_tracker=tracker,
    )
    entrypoint.ask("Read one public alert.")
    assert tracker.projection()["valid_expected_args"] == "MISMATCH"
    assert tracker.projection()["argument_checks"]["page_size"]["state"] == (
        "VALUE_MISMATCH"
    )
    assert tracker.projection()["synthetic_value_match"] == "UNKNOWN"

    repeated_value_tracker = ProbeProofTracker(contract)
    proposal = ProposedToolCall(
        "read_incident_timeline",
        {
            "evidence_types": ["ALERT_EVENT"],
            "service_ids": ["checkout-api"],
            "page_size": 1,
        },
        "repeated-value-call",
    )
    repeated_entrypoint = _entrypoint(
        _config(),
        ScriptedModel(
            [
                lambda _request: ModelStepResult(tool_calls=(proposal,)),
                cited_answer(),
            ]
        ),
        proof_tracker=repeated_value_tracker,
    )
    repeated_entrypoint.ask("The value state = FIRING was already known.")
    assert repeated_value_tracker.projection()["synthetic_value_match"] == "MISMATCH"
    assert build_proof_projection()["valid_expected_args"] == "UNKNOWN"


def test_probe_identity_comparison_emits_only_state_and_reason() -> None:
    tracker = ProbeProofTracker(
        ProbeProofContract(
            "read_incident_timeline",
            {
                "evidence_types": ["ALERT_EVENT"],
                "service_ids": ["checkout-api"],
                "page_size": 1,
            },
        )
    )
    tracker.observe_identity("PRIVATE_RUNTIME_ID", "PRIVATE_RUNTIME_ID")
    assert tracker.projection()["runtime_identity"] == "MATCH"
    assert "PRIVATE_RUNTIME_ID" not in json.dumps(tracker.projection())
    tracker.observe_identity("different-private-id", "expected-private-id")
    assert tracker.projection()["runtime_identity"] == "MISMATCH"
    tracker.observe_identity("observed-private-id", None)
    assert tracker.projection()["runtime_identity"] == "UNKNOWN"


def test_notebook_proof_guard_requires_on_demand_strategy_not_neutral_fixture() -> None:
    snippet = _guard_snippet()
    scenario = SimpleNamespace(comparison=SimpleNamespace(scope=scope()))
    base = {
        "json": json,
        "prove_public_read": True,
        "demo_synthetic_observation": False,
        "scenario": scenario,
        "MLFLOW_AVAILABLE": True,
        "config": SimpleNamespace(
            probe_enabled=True,
            secret_scope="approved-scope",
            secret_key="approved-key",
            model_adapter_config_id="adapter-demo",
        ),
    }

    preloaded_dbutils = _DbutilsStub()
    exec(
        snippet,
        {
            **base,
            "dbutils": preloaded_dbutils,
            "scope": scope(),
            "strategy": ContextMode.PRELOADED,
            "ContextMode": ContextMode,
        },
    )
    assert json.loads(preloaded_dbutils.notebook.result or "")["reason"] == (
        "PROOF_REQUIRES_ON_DEMAND"
    )

    published_scope = scope(
        incident_id="generated-synthetic-incident",
        affected_service_id="payments-db",
    )
    on_demand_dbutils = _DbutilsStub()
    exec(
        snippet,
        {
            **base,
            "dbutils": on_demand_dbutils,
            "scope": published_scope,
            "strategy": ContextMode.ON_DEMAND,
            "ContextMode": ContextMode,
        },
    )
    assert on_demand_dbutils.notebook.result is None

    demo_dbutils = _DbutilsStub()
    exec(  # noqa: S102 - run the notebook's own guard against a stub
        snippet,
        {
            **base,
            "demo_synthetic_observation": True,
            "dbutils": demo_dbutils,
            "scope": published_scope,
            "strategy": ContextMode.ON_DEMAND,
            "ContextMode": ContextMode,
        },
    )
    assert json.loads(demo_dbutils.notebook.result or "")["reason"] == (
        "DEMO_SOURCE_NOT_EVIDENCE"
    )

def test_proof_tracker_requires_on_demand_context() -> None:
    config = NotebookConfig(**config_values(strategy=ContextMode.PRELOADED))
    tracker = ProbeProofTracker(
        ProbeProofContract(
            "read_incident_timeline",
            {
                "evidence_types": ["ALERT_EVENT"],
                "service_ids": ["checkout-api"],
                "page_size": 1,
            },
        )
    )
    with pytest.raises(EntrypointRejected) as caught:
        _entrypoint(config, ScriptedModel([]), proof_tracker=tracker)
    assert caught.value.code == "PROOF_REQUIRES_ON_DEMAND"
