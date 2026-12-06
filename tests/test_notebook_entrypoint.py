"""Checks for the thin notebook entry point and its body-free turn summary.

The notebook source is inspected as text: cells, markers and imports are
checked without executing a notebook or touching Databricks. Investigation
turns use an inline scripted model and fixture sources only.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from incident_investigation import (
    MLFLOW_AVAILABLE,
    ContextMode,
    EntrypointRejected,
    InvestigationEntrypoint,
    InvestigationResponsesAgent,
    NotebookConfig,
    RunBudget,
    StopStatus,
    TraceBridgeConfig,
    redact_span,
)
from incident_investigation.retrieval_tool import SearchReadConfig
from incident_investigation.safe_trace import ExportPermit, InMemoryTraceSink
from tests._investigation_fixtures import (
    SENTINEL,
    ScriptedModel,
    bad_citation_answer,
    cited_answer,
    config_values,
    dispatcher,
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
    config: NotebookConfig, model: ScriptedModel
) -> InvestigationEntrypoint:
    return InvestigationEntrypoint(
        config=config,
        dispatcher=dispatcher(current_scope=config.scope),
        model=model,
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

    class FakeSpan:
        def __init__(self) -> None:
            self.attributes = {"mlflow.spanInputs": SENTINEL, "other": SENTINEL}
            self.inputs: object = SENTINEL
            self.outputs: object = SENTINEL

        def set_inputs(self, value: object) -> None:
            self.inputs = value

        def set_outputs(self, value: object) -> None:
            self.outputs = value

        def set_attribute(self, key: str, value: object) -> None:
            self.attributes[key] = value

    span = FakeSpan()
    redact_span(span)
    assert span.inputs == "[REDACTED]"
    assert span.outputs == "[REDACTED]"
    assert span.attributes["mlflow.spanInputs"] == "[REDACTED]"
    assert span.attributes["other"] == SENTINEL


def test_responses_agent_class_is_importable_without_a_model_call() -> None:
    assert InvestigationResponsesAgent is not None
    assert SearchReadConfig is not None
    assert InMemoryTraceSink is not None
