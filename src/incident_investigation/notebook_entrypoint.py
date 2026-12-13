"""Thin runtime assembly for one notebook investigation session.

This module is the *only* place where a notebook wires the reviewed core into
one entry point.  It does not implement a second tool loop, does not call a
model, and does not choose a snapshot, a secret value or a trace sink.  It
builds one :class:`~incident_investigation.investigation_session.InvestigationSession`
from runtime-owned configuration and exposes body-free summaries of each turn.

The model adapter, the credential resolver and the read sources are injected.
A missing credential reference, an enabled native branch, an unapproved trace
export or a disabled probe stops before any inference or source read.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from .citation_gate import FinalAnswer
from .dispatcher import ProposedToolCall, ToolDispatcher
from .handoff import HandoffCoordinatorModel
from .investigation_session import InvestigationSession, SessionTurn
from .native_context import ContextMode
from .probe_proof import ProbeProofTracker
from .run_budget import RunBudget
from .trace_bridge import (
    APPROVED_TRACE_EXPERIMENT_ID,
    mlflow_export_ready_for,
)
from .safe_trace import (
    ExportPermit,
    TraceInputs,
    TraceRecord,
    TraceRecorder,
)
from .scope import InvestigationScope
from .tool_loop import PairedToolResult, StopStatus

_RUN_ID = re.compile(r"run-[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}\Z")
_TOKEN = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")
_HANDOFF_ID = re.compile(r"handoff-[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}\Z")
_MAX_HANDOFF_TASK_CHARS = 1024


class EntrypointRejected(ValueError):
    """A fixed stop label; the rejected value is never echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class TraceState(StrEnum):
    """What this session actually did with a trace, never a claim of export."""

    PROJECTED_ONLY = "PROJECTED_ONLY"
    EXPORT_DISABLED = "EXPORT_DISABLED"


@dataclass(frozen=True)
class NotebookConfig:
    """Runtime-owned configuration; notebook widgets are validated here.

    ``secret_scope`` and ``secret_key`` are reference *names* only.  The value
    is resolved by a runtime callable at request time and is never an input to
    this object.  ``probe_enabled`` is an explicit operator switch: without it
    no turn can reach a model, even if every other field is valid.
    """

    scope: InvestigationScope
    strategy: ContextMode
    budget: RunBudget
    run_id: str
    model_adapter_config_id: str
    secret_scope: str
    secret_key: str
    trace_sink_id: str = ""
    trace_export_approved: bool = False
    probe_enabled: bool = False
    preload_plan: tuple[ProposedToolCall, ...] = ()
    # Opt-in coordinator/specialist handoff. Disabled by default: when every
    # field below is at its default the single-agent path is unchanged.
    handoff_enabled: bool = False
    handoff_id: str = ""
    handoff_task: str = ""
    handoff_specialist_tools: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if _RUN_ID.fullmatch(self.run_id) is None:
            raise EntrypointRejected("RUN_ID_INVALID")
        for name in (self.model_adapter_config_id, self.secret_scope, self.secret_key):
            if _TOKEN.fullmatch(name) is None:
                raise EntrypointRejected("CONFIG_TOKEN_INVALID")
        if self.scope.native_retrieval:
            # Native is a separate gate; a caller cannot turn it on here.
            raise EntrypointRejected("NATIVE_NOT_APPROVED")
        if self.strategy is ContextMode.ON_DEMAND and self.preload_plan:
            raise EntrypointRejected("PRELOAD_NOT_ALLOWED")
        if self.trace_export_approved and not self.trace_sink_id:
            raise EntrypointRejected("TRACE_SINK_MISSING")
        if self.trace_sink_id and _TOKEN.fullmatch(self.trace_sink_id) is None:
            raise EntrypointRejected("TRACE_SINK_INVALID")
        if self.trace_export_approved and self.trace_sink_id != (
            f"mlflow-experiment:{APPROVED_TRACE_EXPERIMENT_ID}"
        ):
            raise EntrypointRejected("TRACE_SINK_NOT_APPROVED")
        object.__setattr__(self, "preload_plan", tuple(self.preload_plan))
        object.__setattr__(
            self, "handoff_specialist_tools", tuple(self.handoff_specialist_tools)
        )
        self._validate_handoff()

    def _validate_handoff(self) -> None:
        """Fail closed on a partial or out-of-contract handoff configuration.

        Runs at construction, before any source read or model request.  The
        specialist subset must be a strict subset of the preloaded tools:
        a subset covering every preload would hand the specialist the whole
        delivered context and prove nothing about bounded transfer.
        """
        configured = bool(
            self.handoff_id
            or self.handoff_task.strip()
            or self.handoff_specialist_tools
        )
        if not self.handoff_enabled:
            if configured:
                raise EntrypointRejected("HANDOFF_NOT_ENABLED")
            return
        if self.strategy is not ContextMode.PRELOADED or not self.preload_plan:
            raise EntrypointRejected("HANDOFF_REQUIRES_PRELOADED")
        if _HANDOFF_ID.fullmatch(self.handoff_id) is None:
            raise EntrypointRejected("HANDOFF_ID_INVALID")
        task = self.handoff_task.strip()
        if not task or len(task) > _MAX_HANDOFF_TASK_CHARS:
            raise EntrypointRejected("HANDOFF_TASK_INVALID")
        subset = self.handoff_specialist_tools
        preload_tools = {proposal.tool_name for proposal in self.preload_plan}
        if (
            not subset
            or len(set(subset)) != len(subset)
            or any(not _TOKEN.fullmatch(name) for name in subset)
            or not set(subset) < preload_tools
        ):
            raise EntrypointRejected("HANDOFF_SUBSET_INVALID")

    @property
    def session_id(self) -> str:
        """Session identity derived from the run, never from request text."""
        return f"session-{self.run_id}"

    def export_permit(self) -> ExportPermit | None:
        """Return a permit only after the approved bridge is ready in-process."""
        if not self.trace_export_approved or not mlflow_export_ready_for(
            self.trace_sink_id
        ):
            return None
        return ExportPermit(
            sink_id=self.trace_sink_id,
            runtime_approved=True,
            sdk_autolog_disabled=True,
            debug_raw_dump_disabled=True,
        )


@dataclass(frozen=True)
class EntrypointSummary:
    """Body-free view of one turn; no question, claim text or evidence body."""

    run_id: str
    scope_sha256: str
    strategy: str
    turn_index: int
    stop: str
    detail: str
    reason_codes: tuple[str, ...]
    rounds: int
    calls: int
    source_calls: int
    claim_count: int
    gap_count: int
    citation_passed: bool
    granted_citations: tuple[str, ...]
    call_ids: tuple[str, ...]
    protocol_call_ids: tuple[str, ...]
    trace_state: str
    usage: Mapping[str, int]

    def mapping(self) -> dict[str, object]:
        """JSON-safe projection suitable for a notebook display or a probe."""
        return {
            "run_id": self.run_id,
            "scope_sha256": self.scope_sha256,
            "strategy": self.strategy,
            "turn_index": self.turn_index,
            "stop": self.stop,
            "detail": self.detail,
            "reason_codes": list(self.reason_codes),
            "rounds": self.rounds,
            "calls": self.calls,
            "source_calls": self.source_calls,
            "claim_count": self.claim_count,
            "gap_count": self.gap_count,
            "citation_passed": self.citation_passed,
            "granted_citations": list(self.granted_citations),
            "call_ids": list(self.call_ids),
            "protocol_call_ids": list(self.protocol_call_ids),
            "trace_state": self.trace_state,
            "usage": dict(sorted(self.usage.items())),
        }


def parse_preload_plan_json(value: str) -> tuple[ProposedToolCall, ...]:
    """Parse an operator-supplied preload plan into validated proposals.

    The accepted shape is a JSON list of objects with ``tool_name`` and
    ``arguments`` plus an optional ``proposal_id`` - exactly the fields of
    :class:`ProposedToolCall`.  An empty or blank value yields an empty plan,
    which keeps the on-demand behaviour unchanged.  Each entry is built
    through ``ProposedToolCall`` so its existing validation applies; the
    dispatcher re-validates name, arguments and scope again at dispatch.
    Any malformed input raises :class:`EntrypointRejected` with the fixed
    code ``PRELOAD_PLAN_INVALID`` and never echoes the rejected value.
    """
    if not isinstance(value, str):
        raise EntrypointRejected("PRELOAD_PLAN_INVALID")
    text = value.strip()
    if not text:
        return ()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        raise EntrypointRejected("PRELOAD_PLAN_INVALID") from None
    if not isinstance(parsed, list):
        raise EntrypointRejected("PRELOAD_PLAN_INVALID")
    plan: list[ProposedToolCall] = []
    for item in parsed:
        if not isinstance(item, dict):
            raise EntrypointRejected("PRELOAD_PLAN_INVALID")
        if not set(item) <= {"tool_name", "arguments", "proposal_id"}:
            raise EntrypointRejected("PRELOAD_PLAN_INVALID")
        if "tool_name" not in item or "arguments" not in item:
            raise EntrypointRejected("PRELOAD_PLAN_INVALID")
        if not isinstance(item["arguments"], dict):
            raise EntrypointRejected("PRELOAD_PLAN_INVALID")
        try:
            plan.append(
                ProposedToolCall(
                    item["tool_name"],
                    item["arguments"],
                    item.get("proposal_id"),
                )
            )
        except (TypeError, ValueError):
            raise EntrypointRejected("PRELOAD_PLAN_INVALID") from None
    return tuple(plan)


def _answer_counts(answer: FinalAnswer | None) -> tuple[int, int]:
    if answer is None:
        return 0, 0
    return len(answer.claims()), len(answer.gaps)


class InvestigationEntrypoint:
    """Own one session; every turn is delegated to the reviewed core loop."""

    def __init__(
        self,
        *,
        config: NotebookConfig,
        dispatcher: ToolDispatcher,
        model: object,
        recorder: TraceRecorder | None = None,
        proof_tracker: ProbeProofTracker | None = None,
        specialist_model: object | None = None,
    ) -> None:
        if dispatcher.scope_sha256 != config.scope.scope_sha256:
            raise EntrypointRejected("SCOPE_MISMATCH")
        if config.probe_enabled and (not config.secret_scope or not config.secret_key):
            raise EntrypointRejected("SECRET_REF_MISSING")
        if proof_tracker is not None and config.strategy is not ContextMode.ON_DEMAND:
            raise EntrypointRejected("PROOF_REQUIRES_ON_DEMAND")
        if config.handoff_enabled and specialist_model is None:
            raise EntrypointRejected("HANDOFF_SPECIALIST_MISSING")
        if specialist_model is not None and not config.handoff_enabled:
            raise EntrypointRejected("HANDOFF_NOT_ENABLED")
        self._config = config
        self._usage: dict[str, int] = {}
        self._recorder = recorder or TraceRecorder()
        self._proof_tracker = proof_tracker
        self._handoff_model: HandoffCoordinatorModel | None = None
        session_model: object = model
        if config.handoff_enabled:
            assert specialist_model is not None
            self._handoff_model = HandoffCoordinatorModel(
                coordinator=model,  # type: ignore[arg-type] - ModelStep is structural
                specialist=specialist_model,  # type: ignore[arg-type]
                dispatcher=dispatcher,
                handoff_id=config.handoff_id,
                task=config.handoff_task,
                subset_tools=frozenset(config.handoff_specialist_tools),
                budget=config.budget,
            )
            session_model = self._handoff_model
        self._session = InvestigationSession(
            session_id=config.session_id,
            scope=config.scope,
            dispatcher=dispatcher,
            model=session_model,  # type: ignore[arg-type] - ModelStep is structural
            strategy=config.strategy,
            budget=config.budget,
            preload_plan=config.preload_plan,
            proof_tracker=proof_tracker,
        )

    @property
    def config(self) -> NotebookConfig:
        return self._config

    @property
    def session(self) -> InvestigationSession:
        return self._session

    @property
    def proof_tracker(self) -> ProbeProofTracker | None:
        return self._proof_tracker

    def handoff_summary(self, turn: SessionTurn) -> dict[str, object]:
        """Body-free handoff projection for one turn; empty when disabled."""
        if self._handoff_model is None:
            return {}
        answer = turn.run.answer
        citations: set[str] = set()
        if answer is not None:
            for _, claim in answer.claims():
                citations.update(claim.citations)
        return self._handoff_model.summary(frozenset(citations), turn.index)

    @property
    def usage(self) -> dict[str, int]:
        """Observed provider counters only; empty when the route reports none."""
        return dict(self._usage)

    @property
    def usage_observer(self) -> Callable[[Mapping[str, int]], None]:
        """Give the adapter a numeric-only sink; no cost is inferred or capped."""
        return self._observe_usage

    def _observe_usage(self, counts: Mapping[str, int]) -> None:
        for key, value in counts.items():
            if (
                key in {"input_tokens", "output_tokens", "total_tokens"}
                and isinstance(value, int)
                and not isinstance(value, bool)
                and value >= 0
            ):
                self._usage[key] = value

    def merge_usage(self, counts: Mapping[str, int]) -> None:
        """Merge counters observed by the adapter after a successful response."""
        self._observe_usage(counts)

    def ask(self, question: str) -> SessionTurn:
        """Run the first turn through the one reviewed tool loop."""
        if not self._config.probe_enabled:
            raise EntrypointRejected("PROBE_DISABLED")
        if not isinstance(question, str) or not question.strip():
            raise EntrypointRejected("QUESTION_INVALID")
        return self._session.ask(question)

    def follow_up(self, question: str, *, reuse: tuple[str, ...] = ()) -> SessionTurn:
        """Continue in this session only; no cross-session evidence is accepted."""
        if not self._config.probe_enabled:
            raise EntrypointRejected("PROBE_DISABLED")
        if not isinstance(question, str) or not question.strip():
            raise EntrypointRejected("QUESTION_INVALID")
        return self._session.follow_up(question, reuse=reuse)

    def summary(self, turn: SessionTurn) -> EntrypointSummary:
        """Project one turn into identifiers and counts, never claim text."""
        run = turn.run
        answer = run.answer
        claim_count, gap_count = _answer_counts(answer)
        grants = run.citation_check.grants if run.citation_check is not None else {}
        paired: tuple[PairedToolResult, ...] = run.paired_results
        trace_state = (
            TraceState.EXPORT_DISABLED
            if self._config.export_permit() is None
            else TraceState.PROJECTED_ONLY
        )
        return EntrypointSummary(
            run_id=self._config.run_id,
            scope_sha256=self._config.scope.scope_sha256,
            strategy=turn.strategy.value,
            turn_index=turn.index,
            stop=run.stop.value if isinstance(run.stop, StopStatus) else str(run.stop),
            detail=run.detail,
            reason_codes=tuple(run.reason_codes),
            rounds=run.rounds,
            calls=run.calls,
            source_calls=run.source_calls,
            claim_count=claim_count,
            gap_count=gap_count,
            citation_passed=(
                run.citation_check.passed if run.citation_check is not None else False
            ),
            granted_citations=tuple(sorted(grants)),
            call_ids=tuple(item.call_id for item in paired),
            protocol_call_ids=tuple(item.protocol_call_id for item in paired),
            trace_state=trace_state.value,
            usage=self.usage,
        )

    def project_trace(self) -> TraceRecord:
        """Build the T10 body-free projection locally; never call record()."""
        return self._recorder.project(
            TraceInputs(
                run_id=self._config.run_id,
                session=self._session,
                scope=self._config.scope,
                budget=self._config.budget,
                model_adapter_config_id=self._config.model_adapter_config_id,
                usage=self.usage,
            )
        )
