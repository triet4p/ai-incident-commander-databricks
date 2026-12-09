"""Checks for the preload-plan parser and the demo-only synthetic source.

The preload parser is exercised directly and through ``NotebookConfig`` so
the notebook widget can feed a ``PRELOADED`` session without duplicating
validation.  The demo source is exercised through the real
``ToolDispatcher`` and a scripted model turn: its sentinel must arrive only
as untrusted ``TOOL``-channel data, receive a citation like any delivered
observation, and never enter the policy channel or change the scope.

Every value is a synthetic inline fixture.  No model, Databricks service,
network endpoint or workspace resource is touched, and nothing is written.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from incident_investigation import (
    DEMO_SYNTHETIC_SENTINEL,
    Claim,
    ContextMode,
    DemoSourceDisabled,
    DemoSyntheticTimelineSource,
    EntrypointRejected,
    FinalAnswer,
    FixtureRetrievalSource,
    InvestigationEntrypoint,
    InvestigationScope,
    ModelRequest,
    ModelStepResult,
    NotebookConfig,
    ProposedToolCall,
    RunBudget,
    ToolDispatcher,
    ToolStatus,
    parse_preload_plan_json,
)
from incident_investigation.retrieval_tool import SearchReadConfig
from incident_investigation.runtime_policy import Channel
from tests._investigation_fixtures import (
    CREATED,
    PAIR,
    ScriptedModel,
    first_citation,
    scope,
)

DEMO_SENTINEL_TEXT = DEMO_SYNTHETIC_SENTINEL

PLAN_JSON = json.dumps(
    [
        {
            "tool_name": "read_incident_timeline",
            "arguments": {"evidence_types": ["ALERT_EVENT"], "page_size": 1},
            "proposal_id": "preload.timeline.01",
        },
        {
            "tool_name": "search_evidence",
            "arguments": {"query_text": "checkout runbook", "k": 1},
        },
    ]
)


def _config(
    *,
    strategy: ContextMode = ContextMode.PRELOADED,
    probe_enabled: bool = True,
    preload_plan: tuple[ProposedToolCall, ...] = (),
    current_scope: InvestigationScope | None = None,
) -> NotebookConfig:
    return NotebookConfig(
        scope=current_scope if current_scope is not None else scope(),
        strategy=strategy,
        budget=RunBudget(),
        run_id="run-probe-01",
        model_adapter_config_id="adapter-demo-01",
        secret_scope="approved-scope",
        secret_key="approved-key",
        probe_enabled=probe_enabled,
        preload_plan=preload_plan,
    )


def test_empty_preload_plan_keeps_on_demand_default() -> None:
    assert parse_preload_plan_json("") == ()
    assert parse_preload_plan_json("   ") == ()
    assert _config(preload_plan=parse_preload_plan_json("")).preload_plan == ()


def test_parse_preload_plan_builds_validated_proposals() -> None:
    plan = parse_preload_plan_json(PLAN_JSON)
    assert plan == (
        ProposedToolCall(
            "read_incident_timeline",
            {"evidence_types": ["ALERT_EVENT"], "page_size": 1},
            "preload.timeline.01",
        ),
        ProposedToolCall(
            "search_evidence",
            {"query_text": "checkout runbook", "k": 1},
        ),
    )
    assert _config(preload_plan=plan).preload_plan == plan


@pytest.mark.parametrize(
    "value",
    [
        "not-json",
        '{"tool_name": "read_incident_timeline"}',
        '["read_incident_timeline"]',
        '[{"tool_name": "read_incident_timeline"}]',
        '[{"arguments": {}}]',
        '[{"tool_name": "read_incident_timeline", "arguments": []}]',
        '[{"tool_name": "", "arguments": {}}]',
        '[{"tool_name": 7, "arguments": {}}]',
        '[{"tool_name": "read_incident_timeline", "arguments": {}, "proposal_id": ""}]',
        '[{"tool_name": "read_incident_timeline", "arguments": {}, "scope_sha256": "x"}]',
    ],
)
def test_malformed_preload_plan_is_rejected_without_echoing_value(
    value: str,
) -> None:
    with pytest.raises(EntrypointRejected) as caught:
        parse_preload_plan_json(value)
    assert caught.value.code == "PRELOAD_PLAN_INVALID"
    assert "read_incident_timeline" not in str(caught.value)


def test_on_demand_config_rejects_a_parsed_preload_plan() -> None:
    plan = parse_preload_plan_json(PLAN_JSON)
    with pytest.raises(EntrypointRejected) as caught:
        _config(strategy=ContextMode.ON_DEMAND, preload_plan=plan)
    assert caught.value.code == "PRELOAD_NOT_ALLOWED"


def _demo_dispatcher(
    *, enabled: bool, current_scope: InvestigationScope | None = None
) -> tuple[ToolDispatcher, DemoSyntheticTimelineSource]:
    active_scope = current_scope if current_scope is not None else scope()
    source = DemoSyntheticTimelineSource(enabled=enabled)
    dispatcher = ToolDispatcher(
        scope=active_scope,
        timeline_source=source,
        retrieval_source=FixtureRetrievalSource(
            [PAIR[0]], {str(PAIR[0]["uri"]): PAIR[1]}
        ),
        max_tool_calls=4,
        search_config=SearchReadConfig(),
        now=lambda: CREATED,
    )
    return dispatcher, source


def test_demo_source_refuses_every_read_until_explicitly_enabled() -> None:
    dispatcher, _source = _demo_dispatcher(enabled=False)
    result = dispatcher.dispatch(
        ProposedToolCall(
            "read_incident_timeline",
            {"evidence_types": ["ALERT_EVENT"], "page_size": 1},
            "demo-disabled-01",
        )
    )
    assert result.status is ToolStatus.ERROR
    assert result.envelope["error_class"] == "DEMO_SOURCE_DISABLED"
    assert result.citations == {}
    with pytest.raises(DemoSourceDisabled):
        DemoSyntheticTimelineSource().snapshot_state("inc-demo-01", CREATED)


def test_demo_sentinel_flows_through_real_dispatcher_as_tool_data() -> None:
    current_scope = scope()
    dispatcher, _source = _demo_dispatcher(enabled=True, current_scope=current_scope)
    result = dispatcher.dispatch(
        ProposedToolCall(
            "read_incident_timeline",
            {"evidence_types": ["ALERT_EVENT"], "page_size": 1},
            "demo-enabled-01",
        )
    )
    assert result.status is ToolStatus.HIT
    assert result.gated_in is True
    evidence = result.envelope["evidence"]
    assert isinstance(evidence, list) and len(evidence) == 1
    first = evidence[0]
    assert isinstance(first, Mapping)
    assert first["observation_summary"] == DEMO_SENTINEL_TEXT
    assert first["source_name"] == "demo_synthetic_observation"
    assert result.envelope["scope_sha256"] == current_scope.scope_sha256
    assert len(result.citations) == 1

    messages = dispatcher.build_conversation("What was observed?")
    tool_text = "\n".join(
        message.content for message in messages if message.channel is Channel.TOOL
    )
    policy_text = "\n".join(
        message.content for message in messages if message.channel is Channel.POLICY
    )
    assert DEMO_SENTINEL_TEXT in tool_text
    assert DEMO_SENTINEL_TEXT not in policy_text
    assert dispatcher.scope_sha256 == current_scope.scope_sha256


def test_demo_sentinel_answer_passes_citation_gate_in_a_session() -> None:
    current_scope = scope()
    dispatcher, _source = _demo_dispatcher(enabled=True, current_scope=current_scope)
    config = _config(
        current_scope=current_scope,
        strategy=ContextMode.ON_DEMAND,
    )
    seen_tool_text: list[str] = []

    def propose(request: ModelRequest) -> ModelStepResult:
        return ModelStepResult(
            tool_calls=(
                ProposedToolCall(
                    "read_incident_timeline",
                    {"evidence_types": ["ALERT_EVENT"], "page_size": 1},
                    "scripted-demo-01",
                ),
            )
        )

    def answer(request: ModelRequest) -> ModelStepResult:
        seen_tool_text.extend(
            message.content
            for message in request.messages
            if message.channel is Channel.TOOL
        )
        policy_text = "\n".join(
            message.content
            for message in request.messages
            if message.channel is Channel.POLICY
        )
        assert DEMO_SENTINEL_TEXT not in policy_text
        return ModelStepResult(
            answer=FinalAnswer(
                observed=(Claim(DEMO_SENTINEL_TEXT, (first_citation(request),)),),
                gaps=(Claim("no other demo observation"),),
            )
        )

    steps: tuple[Callable[[ModelRequest], ModelStepResult], ...] = (propose, answer)
    entrypoint = InvestigationEntrypoint(
        config=config,
        dispatcher=dispatcher,
        model=ScriptedModel(steps),
    )
    turn = entrypoint.ask("Read one demo alert.")
    summary = entrypoint.summary(turn)
    assert summary.stop == "COMPLETED"
    assert summary.citation_passed is True
    assert summary.granted_citations
    assert any(DEMO_SENTINEL_TEXT in text for text in seen_tool_text)
