"""Checks for the opt-in coordinator/specialist handoff path.

All turns use inline scripted role models and fixture sources only: no
network, provider or Databricks resource is touched.  The assertions pin the
observable contract: the specialist sees only its subset under its own role
policy, its references are re-validated before any merge, and the coordinator
publishes only through the existing citation gate.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence

import pytest

from incident_investigation import (
    Claim,
    ContextMode,
    EntrypointRejected,
    FinalAnswer,
    InvestigationEntrypoint,
    ModelRequest,
    ModelStepResult,
    NotebookConfig,
    ProposedToolCall,
    RunBudget,
    StopStatus,
    build_handoff_request,
    build_probe_exit_result,
)
from incident_investigation.handoff import HandoffRejected
from incident_investigation.runtime_policy import Channel
from tests._investigation_fixtures import (
    ScriptedModel,
    cited_answer,
    config_values,
    dispatcher,
    first_citation,
    propose,
)

TIMELINE_PROPOSAL = ProposedToolCall(
    "read_incident_timeline",
    {
        "evidence_types": ["ALERT_EVENT"],
        "service_ids": ["checkout-api"],
        "page_size": 1,
    },
    "pre.timeline",
)
SEARCH_PROPOSAL = ProposedToolCall(
    "search_evidence", {"query_text": "checkout latency", "k": 1}, "pre.search"
)
TASK = "Assess the timeline alert for checkout-api latency from the subset only."


class CapturingModel:
    """Scripted role model that records every request it is shown."""

    def __init__(
        self, steps: Sequence[Callable[[ModelRequest], ModelStepResult]]
    ) -> None:
        self._steps = list(steps)
        self.requests: list[ModelRequest] = []
        self.calls = 0

    def next_step(self, request: ModelRequest) -> ModelStepResult:
        self.requests.append(request)
        self.calls += 1
        return self._steps.pop(0)(request)


def _citation_for(request: ModelRequest, tool_name: str) -> str:
    for paired in request.paired_results:
        if paired.tool_name == tool_name and paired.citations:
            return next(iter(paired.citations.values()))
    raise AssertionError(f"no citation available for {tool_name}")


def specialist_answer() -> Callable[[ModelRequest], ModelStepResult]:
    def step(request: ModelRequest) -> ModelStepResult:
        citation = _citation_for(request, "read_incident_timeline")
        return ModelStepResult(
            answer=FinalAnswer(
                observed=(Claim("alert state = FIRING", (citation,)),),
                hypotheses=(Claim("causation is unproven"),),
                gaps=(Claim("no deployment signal in the subset"),),
            )
        )

    return step


def coordinator_answer() -> Callable[[ModelRequest], ModelStepResult]:
    def step(request: ModelRequest) -> ModelStepResult:
        timeline = _citation_for(request, "read_incident_timeline")
        search = _citation_for(request, "search_evidence")
        return ModelStepResult(
            answer=FinalAnswer(
                observed=(
                    Claim("alert state = FIRING", (timeline,)),
                    Claim("runbook matches checkout latency", (search,)),
                ),
                gaps=(Claim("no deployment observation in scope"),),
            )
        )

    return step


def _handoff_config(**changes: object) -> NotebookConfig:
    values = config_values(
        budget=RunBudget(
            max_rounds=4,
            max_tool_calls=4,
            max_session_tool_calls=8,
            wall_clock_timeout_s=60.0,
            model_request_timeout_s=20.0,
        ),
        strategy=ContextMode.PRELOADED,
        probe_enabled=True,
        preload_plan=(TIMELINE_PROPOSAL, SEARCH_PROPOSAL),
        handoff_enabled=True,
        handoff_id="handoff-test-01",
        handoff_task=TASK,
        handoff_specialist_tools=("read_incident_timeline",),
    )
    values.update(changes)
    return NotebookConfig(**values)  # type: ignore[arg-type]


def _handoff_entrypoint(
    specialist: CapturingModel,
    coordinator: CapturingModel,
    *,
    config: NotebookConfig | None = None,
    timeline_rows: Sequence[Mapping[str, object]] | None = None,
):
    cfg = config or _handoff_config()
    disp = dispatcher(
        current_scope=cfg.scope,
        max_tool_calls=cfg.budget.max_session_tool_calls,
        timeline_rows=timeline_rows,
    )
    entrypoint = InvestigationEntrypoint(
        config=cfg,
        dispatcher=disp,
        model=coordinator,
        specialist_model=specialist,
    )
    return entrypoint, disp


def test_handoff_merges_specialist_subset_through_the_gate() -> None:
    specialist = CapturingModel([specialist_answer()])
    coordinator = CapturingModel([coordinator_answer()])
    entrypoint, _ = _handoff_entrypoint(specialist, coordinator)

    turn = entrypoint.ask("What happened to checkout-api latency?")

    assert turn.run.stop is StopStatus.COMPLETED
    assert turn.run.citation_check is not None
    assert turn.run.citation_check.passed
    assert specialist.calls == 1
    # The specialist saw only the timeline envelope, under its own policy,
    # with the handoff task as the only user text.
    seen = specialist.requests[0]
    tool_messages = [m for m in seen.messages if m.channel is Channel.TOOL]
    assert len(tool_messages) == 1
    assert tool_messages[0].call_id is not None
    assert "read_incident_timeline" in tool_messages[0].content
    assert "search_evidence" not in tool_messages[0].content
    policy_text = "\n".join(
        m.content for m in seen.messages if m.channel is Channel.POLICY
    )
    assert "evidence specialist" in policy_text
    assert "read-only incident investigator" not in policy_text
    user_text = "\n".join(
        m.content for m in seen.messages if m.channel is Channel.USER
    )
    assert TASK in user_text
    assert "What happened to checkout-api latency?" not in user_text
    # The coordinator received the assessment as untrusted merge context.
    coordinator_text = "\n".join(
        m.content
        for m in coordinator.requests[0].messages
        if m.channel is Channel.USER
    )
    assert "SPECIALIST ASSESSMENT (untrusted data" in coordinator_text
    assert "alert state = FIRING" in coordinator_text
    # Body-free linkage: specialist refs flow into the published citations.
    summary = entrypoint.handoff_summary(turn)
    timeline_citation = _citation_for(specialist.requests[0], "read_incident_timeline")
    assert summary["specialist_used_citations"] == [timeline_citation]
    assert summary["merged_citations"] == [timeline_citation]
    assert summary["specialist_steps"] == 1
    assert summary["ref_count"] == 1
    assert summary["subset_call_ids"]
    exit_payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )
    handoff = exit_payload["handoff"]
    assert isinstance(handoff, dict)
    assert handoff["merged"] is True
    assert handoff["merged_citations"] == [timeline_citation]
    assert handoff["specialist_gap_count"] == 1
    assert handoff["specialist_uncertainty_count"] == 2


def test_handoff_default_path_is_unchanged() -> None:
    config = NotebookConfig(
        strategy=ContextMode.ON_DEMAND,
        probe_enabled=True,
        **config_values(),
    )
    model = ScriptedModel([propose(), cited_answer()])
    entrypoint = InvestigationEntrypoint(
        config=config,
        dispatcher=dispatcher(current_scope=config.scope),
        model=model,
    )
    turn = entrypoint.ask("What happened?")
    assert turn.run.stop is StopStatus.COMPLETED
    assert entrypoint.handoff_summary(turn) == {}
    exit_payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )
    assert exit_payload["handoff"] == {}


def test_handoff_specialist_tool_proposal_fails_closed() -> None:
    def propose_tools(_request: ModelRequest) -> ModelStepResult:
        return ModelStepResult(
            tool_calls=(
                ProposedToolCall(
                    "search_evidence",
                    {"query_text": "checkout latency", "k": 1},
                    "specialist-extra",
                ),
            )
        )

    specialist = CapturingModel([propose_tools])
    coordinator = CapturingModel([coordinator_answer()])
    entrypoint, disp = _handoff_entrypoint(specialist, coordinator)

    turn = entrypoint.ask("What happened to checkout-api latency?")

    assert turn.run.stop is StopStatus.ERROR
    assert turn.run.detail == "HANDOFF_SPECIALIST_TOOL_FORBIDDEN"
    assert turn.run.answer is None
    assert coordinator.calls == 0
    # Only the two pinned preload reads reached a source (timeline read plus
    # retrieval snapshot/byte reads); the specialist caused no dispatch.
    assert {item.tool_name for item in turn.run.paired_results} == {
        "read_incident_timeline",
        "search_evidence",
    }
    assert disp.source_calls == 3


def test_handoff_specialist_unresolved_reference_fails_closed() -> None:
    def alien_citation(_request: ModelRequest) -> ModelStepResult:
        return ModelStepResult(
            answer=FinalAnswer(
                observed=(Claim("unsubsetted fact", ("cit1_" + "0" * 64,)),)
            )
        )

    specialist = CapturingModel([alien_citation])
    coordinator = CapturingModel([coordinator_answer()])
    entrypoint, _ = _handoff_entrypoint(specialist, coordinator)

    turn = entrypoint.ask("What happened to checkout-api latency?")

    assert turn.run.stop is StopStatus.ERROR
    assert turn.run.detail == "HANDOFF_SPECIALIST_REF_INVALID"
    assert turn.run.answer is None
    assert coordinator.calls == 0


def test_handoff_unverified_subset_fails_before_specialist_inference() -> None:
    specialist = CapturingModel([specialist_answer()])
    coordinator = CapturingModel([coordinator_answer()])
    entrypoint, _ = _handoff_entrypoint(
        specialist, coordinator, timeline_rows=()
    )

    turn = entrypoint.ask("What happened to checkout-api latency?")

    assert turn.run.stop is StopStatus.ERROR
    assert turn.run.detail == "HANDOFF_SUBSET_UNVERIFIED"
    assert turn.run.answer is None
    assert specialist.calls == 0
    assert coordinator.calls == 0


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        (
            {"strategy": ContextMode.ON_DEMAND, "preload_plan": ()},
            "HANDOFF_REQUIRES_PRELOADED",
        ),
        (
            {"handoff_specialist_tools": ("read_incident_timeline", "search_evidence")},
            "HANDOFF_SUBSET_INVALID",
        ),
        ({"handoff_specialist_tools": ("unknown_tool",)}, "HANDOFF_SUBSET_INVALID"),
        ({"handoff_specialist_tools": ()}, "HANDOFF_SUBSET_INVALID"),
        ({"handoff_task": "  "}, "HANDOFF_TASK_INVALID"),
        ({"handoff_id": "not-a-handoff"}, "HANDOFF_ID_INVALID"),
    ],
)
def test_handoff_config_rejects_before_any_io(
    changes: dict[str, object], code: str
) -> None:
    with pytest.raises(EntrypointRejected) as raised:
        _handoff_config(**changes)
    assert raised.value.code == code


def test_handoff_requires_specialist_model_and_rejects_stray_one() -> None:
    config = _handoff_config()
    disp = dispatcher(current_scope=config.scope)
    with pytest.raises(EntrypointRejected) as raised:
        InvestigationEntrypoint(
            config=config,
            dispatcher=disp,
            model=ScriptedModel([]),
        )
    assert raised.value.code == "HANDOFF_SPECIALIST_MISSING"
    assert disp.source_calls == 0

    plain = NotebookConfig(
        strategy=ContextMode.ON_DEMAND,
        probe_enabled=True,
        **config_values(),
    )
    with pytest.raises(EntrypointRejected) as stray:
        InvestigationEntrypoint(
            config=plain,
            dispatcher=dispatcher(current_scope=plain.scope),
            model=ScriptedModel([]),
            specialist_model=ScriptedModel([]),
        )
    assert stray.value.code == "HANDOFF_NOT_ENABLED"


def test_build_handoff_request_rejects_scope_mismatch() -> None:
    specialist = CapturingModel([specialist_answer()])
    coordinator = CapturingModel([coordinator_answer()])
    entrypoint, _ = _handoff_entrypoint(specialist, coordinator)
    turn = entrypoint.ask("What happened to checkout-api latency?")
    with pytest.raises(HandoffRejected) as raised:
        build_handoff_request(
            handoff_id="handoff-test-01",
            task=TASK,
            scope_sha256="sc1_" + "0" * 64,
            subset_tools=frozenset({"read_incident_timeline"}),
            paired_results=turn.run.paired_results,
        )
    assert raised.value.code == "HANDOFF_SCOPE_MISMATCH"


def test_handoff_summary_is_bound_to_the_turn_that_ran_it() -> None:
    specialist = CapturingModel([specialist_answer()])
    coordinator = CapturingModel([coordinator_answer(), cited_answer()])
    entrypoint, _ = _handoff_entrypoint(specialist, coordinator)

    first = entrypoint.ask("What happened to checkout-api latency?")
    assert first.run.stop is StopStatus.COMPLETED
    first_summary = entrypoint.handoff_summary(first)
    assert first_summary["merged"] is True
    assert first_summary["merged_citations"]

    second = entrypoint.follow_up("Does the same cutoff still support that?")
    assert second.run.stop is StopStatus.COMPLETED
    # The specialist does not run again, and nothing from turn one leaks
    # into the follow-up turn's handoff reporting.
    assert specialist.calls == 1
    assert entrypoint.handoff_summary(second) == {}
    assert coordinator.requests[1].paired_results
    assert first_citation(coordinator.requests[1])
    exit_payload = build_probe_exit_result(
        entrypoint=entrypoint, trace=entrypoint.project_trace()
    )
    assert exit_payload["handoff"] == {}
    # The first turn keeps its own bound summary afterwards.
    assert entrypoint.handoff_summary(first)["merged"] is True
