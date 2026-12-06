"""Targeted checks for neutral smoke-plan validation and body-free projection.

All values below are synthetic inline inputs.  No case document, evaluator
label, private expectation, model, network or workspace resource is involved.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import pytest

from incident_investigation import (
    AgentInput,
    ContextMode,
    EvidenceRole,
    FollowUpInput,
    InvestigationScope,
    PublicCase,
    ScenarioRejected,
    build_neutral_scenarios,
)
from synthetic_incidents.serialization import canonical_json

AGENT_INPUT = {
    "incident_id": "incident-neutral-present",
    "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
    "question": "What can be observed by the cutoff?",
}
PUBLIC_CASE = {"case_id": "neutral-present", "agent_input": AGENT_INPUT}


def _reject(code: str, action: Callable[[], object]) -> None:
    with pytest.raises(ScenarioRejected) as caught:
        action()
    assert caught.value.code == code


def test_agent_input_accepts_exactly_the_three_allowed_fields() -> None:
    parsed = AgentInput.from_mapping(AGENT_INPUT)
    assert parsed.mapping() == AGENT_INPUT

    missing = dict(AGENT_INPUT)
    del missing["question"]
    _reject("MISSING_AGENT_FIELDS", lambda: AgentInput.from_mapping(missing))
    _reject(
        "UNKNOWN_AGENT_FIELDS",
        lambda: AgentInput.from_mapping({**AGENT_INPUT, "release_state": "sentinel"}),
    )
    _reject(
        "INVALID_CUTOFF",
        lambda: AgentInput.from_mapping(
            {**AGENT_INPUT, "diagnostic_cutoff_utc": "2030-04-15T14:20:00+00:00"}
        ),
    )
    _reject(
        "QUESTION_TOO_LONG",
        lambda: AgentInput.from_mapping({**AGENT_INPUT, "question": "x" * 513}),
    )


def test_public_case_rejects_evaluator_metadata() -> None:
    assert PublicCase.from_mapping(PUBLIC_CASE).agent_input.mapping() == AGENT_INPUT
    for field in (
        "release_state",
        "label",
        "rubric",
        "expected_evidence",
        "case_score",
        "root_cause",
        "ground_truth",
    ):
        _reject(
            "UNKNOWN_CASE_FIELDS",
            lambda field=field: PublicCase.from_mapping(
                {**PUBLIC_CASE, field: "harmless-sentinel"}
            ),
        )


def test_follow_up_cannot_restate_scope_or_incident() -> None:
    assert FollowUpInput.from_mapping({"question": "Still true?"}).question == (
        "Still true?"
    )
    for field in ("incident_id", "diagnostic_cutoff_utc", "case_id"):
        _reject(
            "UNKNOWN_FOLLOW_UP_FIELDS",
            lambda field=field: FollowUpInput.from_mapping(
                {"question": "Still true?", field: "sentinel"}
            ),
        )


def test_each_case_has_one_shared_scope_for_both_strategies() -> None:
    present, missing = build_neutral_scenarios()

    assert present.evidence_role is EvidenceRole.EVIDENCE_PRESENT
    assert missing.evidence_role is EvidenceRole.EVIDENCE_MISSING
    assert present.case.agent_input.question == missing.case.agent_input.question
    assert present.comparison.scope_sha256 != missing.comparison.scope_sha256

    for scenario in (present, missing):
        plan = scenario.comparison
        assert plan.modes == (ContextMode.PRELOADED, ContextMode.ON_DEMAND)
        assert plan.scope.native_retrieval is False
        assert scenario.case.agent_input.incident_id == plan.scope.incident_id
        assert (
            scenario.case.agent_input.diagnostic_cutoff_utc
            == (plan.mapping()["as_of_utc"])
        )
        assert plan.mapping()["follow_up_scope_sha256"] == plan.scope_sha256
        assert plan.mapping()["budget"]["max_session_tool_calls"] == (
            plan.budget.max_session_tool_calls
        )
        assert plan.mapping()["budget"]["model_request_timeout_s"] == (
            plan.budget.model_request_timeout_s
        )

    left, right = present.comparison.mapping(), missing.comparison.mapping()
    for field in (
        "as_of_utc",
        "batch_id",
        "manifest_version",
        "retrieval_snapshot_sha256",
        "unit_config_sha256",
        "ranking_config_sha256",
        "retrieval_engine",
        "model_adapter_config_id",
        "budget",
        "context_modes",
    ):
        assert left[field] == right[field], field


def test_projection_is_body_free_and_has_no_private_field_names() -> None:
    present, missing = build_neutral_scenarios()
    rendered = canonical_json([present.mapping(), missing.mapping()])

    for forbidden in (
        "Using only observations",
        "incident-neutral-",
        "release_state",
        "label",
        "rubric",
        "ground_truth",
        "expected_",
        "case_score",
        "root_cause",
        "secret",
        "token",
        "snippet",
        "prompt",
    ):
        assert forbidden not in rendered, forbidden

    projection = present.mapping()
    assert canonical_json(projection) == canonical_json(present.mapping())
    agent_digest = projection["agent_input_digest"]
    scenario_digest = projection["scenario_digest"]
    assert isinstance(agent_digest, str) and agent_digest.startswith("ai1_")
    assert isinstance(scenario_digest, str) and scenario_digest.startswith("scn1_")


def test_mismatched_cutoff_and_native_branch_are_refused() -> None:
    present, _ = build_neutral_scenarios()
    changed_input = replace(
        present.case.agent_input, diagnostic_cutoff_utc="2030-04-15T14:30:00Z"
    )
    _reject(
        "CUTOFF_MISMATCH",
        lambda: replace(present, case=replace(present.case, agent_input=changed_input)),
    )

    native_scope = InvestigationScope.from_mapping(
        {**present.comparison.scope.mapping(), "native_retrieval": True}
    )
    _reject(
        "NATIVE_NOT_ALLOWED",
        lambda: replace(present.comparison, scope=native_scope),
    )
    _reject(
        "INVALID_MODE_SET",
        lambda: replace(present.comparison, modes=(ContextMode.PRELOADED,)),
    )
