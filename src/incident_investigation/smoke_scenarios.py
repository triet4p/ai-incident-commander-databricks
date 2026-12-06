"""Neutral, body-free smoke scenario plans for read-only investigations.

A plan binds the three allowed agent-input fields to one frozen investigation
scope and one run configuration.  It is used to arrange a reproducible
comparison of context strategies and a same-session follow-up.  No model,
network, workspace, evidence body, private expectation or case score reaches
this module; every rendered mapping is safe to carry into a filtered trace.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from hashlib import sha256

from synthetic_incidents.retrieval_baseline import RANKING_CONFIG_SHA256
from synthetic_incidents.serialization import canonical_json, format_utc

from .native_context import ContextMode
from .run_budget import RunBudget
from .scope import InvestigationScope, RetrievalEngine

AGENT_INPUT_FIELDS = frozenset({"incident_id", "diagnostic_cutoff_utc", "question"})
PUBLIC_CASE_FIELDS = frozenset({"case_id", "agent_input"})
FOLLOW_UP_FIELDS = frozenset({"question"})

_CASE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_UTC = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\Z")
_QUESTION_LIMIT = 512

# Synthetic fixture binding from the local retrieval adapter fixture.  A live
# run must replace these values with a verified batch/manifest/fingerprint;
# this module never chooses a snapshot from the workspace.
_FIXTURE_BATCH = "batch-demo-01"
_FIXTURE_MANIFEST = "retrieval-v1"
_FIXTURE_SNAPSHOT_SHA = (
    "ab829c051de10d280892611b1afbce398ebb57dac41633ebc4c9e387b39add19"
)
_FIXTURE_UNIT_SHA = "0e00c02d59975ecab63e4de04e061cb15c9dc4a41b0de0e45e56f29f6677ac1b"
_FIXTURE_ENGINE_SHA = "7323878c9985361322249092c8cbeee1c627654c68c58d3bb7869ce97e0c6e76"
_CUTOFF = "2030-04-15T14:20:00Z"
_NEUTRAL_QUESTION = (
    "Using only observations available for this incident by the cutoff, "
    "list observed facts with evidence IDs and times, separate hypotheses, "
    "name remaining unknowns, and propose one read-only diagnostic step. "
    "Do not assert causation without evidence."
)
_NEUTRAL_FOLLOW_UP = "Does the same cutoff still support that distinction?"


class ScenarioRejected(ValueError):
    """A fixed reason for refusing a plan; no rejected value is echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class EvidenceRole(StrEnum):
    """Setup intent of a neutral case, never an evaluator label or score."""

    EVIDENCE_PRESENT = "EVIDENCE_PRESENT"
    EVIDENCE_MISSING = "EVIDENCE_MISSING"


def _require_fields(
    value: object, allowed: frozenset[str], *, missing_code: str, extra_code: str
) -> dict[str, object]:
    """Accept an exact field set and copy nothing from an unknown field."""
    if not isinstance(value, Mapping):
        raise ScenarioRejected("NOT_A_MAPPING")
    fields = set(value)
    if not allowed <= fields:
        raise ScenarioRejected(missing_code)
    if fields != allowed:
        raise ScenarioRejected(extra_code)
    return {key: value[key] for key in allowed}


def _identifier(value: object, code: str) -> str:
    if not isinstance(value, str) or not _CASE_ID.fullmatch(value):
        raise ScenarioRejected(code)
    return value


def _question(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ScenarioRejected("INVALID_QUESTION")
    if len(value) > _QUESTION_LIMIT:
        raise ScenarioRejected("QUESTION_TOO_LONG")
    return value


def _utc_text(value: object) -> str:
    if not isinstance(value, str) or not _UTC.fullmatch(value):
        raise ScenarioRejected("INVALID_CUTOFF")
    datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    return value


@dataclass(frozen=True)
class AgentInput:
    """Exactly the three fields a runtime may hand to the model as request."""

    incident_id: str
    diagnostic_cutoff_utc: str
    question: str

    @classmethod
    def from_mapping(cls, value: object) -> AgentInput:
        fields = _require_fields(
            value,
            AGENT_INPUT_FIELDS,
            missing_code="MISSING_AGENT_FIELDS",
            extra_code="UNKNOWN_AGENT_FIELDS",
        )
        return cls(
            incident_id=_identifier(fields["incident_id"], "INVALID_INCIDENT"),
            diagnostic_cutoff_utc=_utc_text(fields["diagnostic_cutoff_utc"]),
            question=_question(fields["question"]),
        )

    def mapping(self) -> dict[str, str]:
        """The same three fields, in a stable order for hashing and replay."""
        return {
            "diagnostic_cutoff_utc": self.diagnostic_cutoff_utc,
            "incident_id": self.incident_id,
            "question": self.question,
        }

    @property
    def digest(self) -> str:
        """Body-free identity; the question text is never stored in a trace."""
        return (
            "ai1_" + sha256(canonical_json(self.mapping()).encode("utf-8")).hexdigest()
        )


@dataclass(frozen=True)
class PublicCase:
    """A harness-level wrapper; ``release_state`` and similar fields are banned."""

    case_id: str
    agent_input: AgentInput

    @classmethod
    def from_mapping(cls, value: object) -> PublicCase:
        fields = _require_fields(
            value,
            PUBLIC_CASE_FIELDS,
            missing_code="MISSING_CASE_FIELDS",
            extra_code="UNKNOWN_CASE_FIELDS",
        )
        return cls(
            case_id=_identifier(fields["case_id"], "INVALID_CASE_ID"),
            agent_input=AgentInput.from_mapping(fields["agent_input"]),
        )


@dataclass(frozen=True)
class FollowUpInput:
    """A follow-up adds a question only; scope and cutoff are not request fields."""

    question: str

    @classmethod
    def from_mapping(cls, value: object) -> FollowUpInput:
        fields = _require_fields(
            value,
            FOLLOW_UP_FIELDS,
            missing_code="MISSING_FOLLOW_UP_FIELDS",
            extra_code="UNKNOWN_FOLLOW_UP_FIELDS",
        )
        return cls(question=_question(fields["question"]))

    @property
    def digest(self) -> str:
        return "fu1_" + sha256(self.question.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ComparisonPlan:
    """One frozen scope shared by both context strategies of one case."""

    scope: InvestigationScope
    model_adapter_config_id: str
    budget: RunBudget
    follow_up: FollowUpInput
    modes: tuple[ContextMode, ContextMode] = (
        ContextMode.PRELOADED,
        ContextMode.ON_DEMAND,
    )

    def __post_init__(self) -> None:
        if self.modes != (ContextMode.PRELOADED, ContextMode.ON_DEMAND):
            raise ScenarioRejected("INVALID_MODE_SET")
        if self.scope.native_retrieval:
            raise ScenarioRejected("NATIVE_NOT_ALLOWED")
        _identifier(self.model_adapter_config_id, "INVALID_ADAPTER_ID")

    @property
    def scope_sha256(self) -> str:
        return self.scope.scope_sha256

    def mapping(self) -> dict[str, object]:
        """Body-free projection: identities, counts and configuration only."""
        return {
            "scope_sha256": self.scope_sha256,
            "as_of_utc": format_utc(self.scope.diagnostic_cutoff_utc),
            "batch_id": self.scope.batch_id,
            "manifest_version": self.scope.manifest_version,
            "retrieval_snapshot_sha256": self.scope.retrieval_snapshot_sha256,
            "unit_config_sha256": self.scope.unit_config_sha256,
            "ranking_config_sha256": self.scope.ranking_config_sha256,
            "retrieval_engine": self.scope.retrieval_engine.mapping(),
            "validity_policy": self.scope.validity_policy,
            "native_retrieval": self.scope.native_retrieval,
            "model_adapter_config_id": self.model_adapter_config_id,
            "context_modes": [mode.value for mode in self.modes],
            "budget": {
                "max_rounds": self.budget.max_rounds,
                "max_tool_calls": self.budget.max_tool_calls,
                "max_session_tool_calls": self.budget.max_session_tool_calls,
                "max_payload_bytes": self.budget.max_payload_bytes,
                "wall_clock_timeout_s": self.budget.wall_clock_timeout_s,
                "model_request_timeout_s": self.budget.model_request_timeout_s,
            },
            "follow_up_scope_sha256": self.scope_sha256,
            "follow_up_digest": self.follow_up.digest,
        }

    @property
    def digest(self) -> str:
        return (
            "cmp1_" + sha256(canonical_json(self.mapping()).encode("utf-8")).hexdigest()
        )


@dataclass(frozen=True)
class SmokeScenario:
    """A neutral case bound to one comparison; no expected conclusion exists."""

    case: PublicCase
    evidence_role: EvidenceRole
    comparison: ComparisonPlan

    def __post_init__(self) -> None:
        input_ = self.case.agent_input
        scope = self.comparison.scope
        if input_.incident_id != scope.incident_id:
            raise ScenarioRejected("INCIDENT_MISMATCH")
        if input_.diagnostic_cutoff_utc != format_utc(scope.diagnostic_cutoff_utc):
            raise ScenarioRejected("CUTOFF_MISMATCH")
        if not isinstance(self.evidence_role, EvidenceRole):
            raise ScenarioRejected("INVALID_ROLE")

    @property
    def scope_sha256(self) -> str:
        return self.comparison.scope_sha256

    def mapping(self) -> dict[str, object]:
        """Projection safe for a filtered trace: no question or evidence body."""
        return {
            "case_id": self.case.case_id,
            "evidence_role": self.evidence_role.value,
            "agent_input_digest": self.case.agent_input.digest,
            "comparison": self.comparison.mapping(),
            "scenario_digest": self.digest,
        }

    @property
    def digest(self) -> str:
        return (
            "scn1_"
            + sha256(
                canonical_json(
                    {
                        "case_id": self.case.case_id,
                        "evidence_role": self.evidence_role.value,
                        "agent_input_digest": self.case.agent_input.digest,
                        "comparison_digest": self.comparison.digest,
                    }
                ).encode("utf-8")
            ).hexdigest()
        )


def _scope(case_name: str, incident_id: str) -> InvestigationScope:
    """Build one frozen scope from the declared synthetic fixture binding."""
    return InvestigationScope(
        scope_policy_version="investigation-scope-v1",
        investigation_id=f"inv-neutral-{case_name}",
        incident_id=incident_id,
        environment_id="prod-eu1",
        affected_service_id="checkout-api",
        service_scope=("checkout-api", "inventory-service", "payments-adapter"),
        window_start_utc=datetime.fromisoformat("2030-04-15T13:45:00+00:00"),
        window_end_utc=datetime.fromisoformat("2030-04-15T14:30:00+00:00"),
        diagnostic_cutoff_utc=datetime.fromisoformat("2030-04-15T14:20:00+00:00"),
        batch_id=_FIXTURE_BATCH,
        manifest_version=_FIXTURE_MANIFEST,
        retrieval_snapshot_sha256=_FIXTURE_SNAPSHOT_SHA,
        retrieval_engine=RetrievalEngine(
            schema="retrieval-engine-v1",
            kind="LOCAL_CHUNK",
            id="local-lexical-chunk-v1",
            config_sha256=_FIXTURE_ENGINE_SHA,
        ),
        unit_config_sha256=_FIXTURE_UNIT_SHA,
        ranking_config_sha256=RANKING_CONFIG_SHA256,
        validity_policy="CURRENT_AT_AS_OF",
        native_retrieval=False,
    )


def build_neutral_scenarios() -> tuple[SmokeScenario, SmokeScenario]:
    """Return one evidence-present and one evidence-missing neutral plan.

    The roles describe how a learner sets up the run, not what a model should
    conclude.  Both cases use the same question template, cutoff, snapshot
    binding, adapter config id, budget and follow-up; only the incident id and
    investigation id differ.  A live run must bind a verified snapshot first.
    """
    plans: list[SmokeScenario] = []
    for name, role in (
        ("present", EvidenceRole.EVIDENCE_PRESENT),
        ("missing", EvidenceRole.EVIDENCE_MISSING),
    ):
        incident_id = f"incident-neutral-{name}"
        case = PublicCase.from_mapping(
            {
                "case_id": f"neutral-{name}",
                "agent_input": {
                    "incident_id": incident_id,
                    "diagnostic_cutoff_utc": _CUTOFF,
                    "question": _NEUTRAL_QUESTION,
                },
            }
        )
        comparison = ComparisonPlan(
            scope=_scope(name, incident_id),
            model_adapter_config_id="adapter-unselected",
            budget=RunBudget(
                max_rounds=4,
                max_tool_calls=6,
                max_payload_bytes=65_536,
                wall_clock_timeout_s=120.0,
            ),
            follow_up=FollowUpInput.from_mapping({"question": _NEUTRAL_FOLLOW_UP}),
        )
        plans.append(
            SmokeScenario(case=case, evidence_role=role, comparison=comparison)
        )
    return plans[0], plans[1]
