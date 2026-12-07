"""Model-independent orchestration of read-only tool calls.

The runtime owns the question assembly, the protocol-to-runtime call binding,
the budgets and the citation gate.  A model adapter only implements
:class:`ModelStep`: it returns proposed calls or a final answer; it cannot
supply a tool result, a channel, a scope or a citation.  Each proposal gets
one runtime ``call_id`` from the dispatcher and one paired record that carries
both that id and the model protocol id, so a later adapter can return the
result on the exact call that requested it.

This module performs no model call, HTTP request, Databricks query or
workspace write.  It is the loop a real adapter plugs into, not evidence of a
live tool-calling round.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from synthetic_incidents.serialization import canonical_json

from .citation_gate import CitationCheck, FinalAnswer, check_answer
from .dispatcher import ProposedToolCall, ToolDispatcher
from .envelope import CONTRACT_VERSION, ReasonCode, ToolStatus
from .probe_proof import ProbeProofTracker
from .run_budget import RunBudget
from .runtime_policy import Message, UntrustedContent

# Protocol ids are controlled by the caller's adapter, but they must not
# impersonate runtime-owned key namespaces (call ids, envelopes, citations).
_PROTOCOL_ID = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")
_RESERVED_PREFIXES = ("call-", "cit1_", "env1_", "obs1_", "chk1_", "sc1_")


class StopStatus(StrEnum):
    """Contract stop states; a stop is never rewritten into a confident answer."""

    COMPLETED = "COMPLETED"
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"
    GUARD_FAILED = "GUARD_FAILED"
    CITATION_REJECTED = "CITATION_REJECTED"
    ERROR = "ERROR"



class AnswerRejectionSubtype(StrEnum):
    """Closed answer-contract checks used only for a safe failed-answer summary."""

    INVALID_JSON = "INVALID_JSON"
    ROOT_NOT_OBJECT = "ROOT_NOT_OBJECT"
    SECTION_NOT_ARRAY = "SECTION_NOT_ARRAY"
    CLAIM_NOT_OBJECT = "CLAIM_NOT_OBJECT"
    CLAIM_TEXT_INVALID = "CLAIM_TEXT_INVALID"
    CLAIM_CITATIONS_INVALID = "CLAIM_CITATIONS_INVALID"
    CLAIM_SCOPE_INVALID = "CLAIM_SCOPE_INVALID"


class ResponseFinishReasonClass(StrEnum):
    """Closed classes for the response finish-reason field."""

    MISSING = "MISSING"
    STOP = "STOP"
    TOOL_CALLS = "TOOL_CALLS"
    LENGTH = "LENGTH"
    CONTENT_FILTER = "CONTENT_FILTER"
    OTHER = "OTHER"


class AnswerContentJsonType(StrEnum):
    """JSON value category, never the value itself."""

    INVALID_JSON = "INVALID_JSON"
    OBJECT = "OBJECT"
    ARRAY = "ARRAY"
    STRING = "STRING"
    NUMBER = "NUMBER"
    BOOLEAN = "BOOLEAN"
    NULL = "NULL"


@dataclass(frozen=True)
class FailedAnswerDiagnostic:
    """Body-free metadata explaining one rejected answer contract."""

    rejection_subtype: AnswerRejectionSubtype
    finish_reason_class: ResponseFinishReasonClass
    content_json_type: AnswerContentJsonType


@dataclass(frozen=True)
class FailedModelExchange:
    """Body-free counters and a closed finish-reason class for one failure."""

    finish_reason_class: str
    usage: tuple[tuple[str, int], ...]


class ModelStepFailed(Exception):
    """A fixed adapter failure label; raw exception text is never propagated."""

    def __init__(
        self,
        label: str,
        *,
        diagnostic: str = "",
        exchange: FailedModelExchange | None = None,
        answer_diagnostic: FailedAnswerDiagnostic | None = None,
    ) -> None:
        super().__init__(label)
        self.label = label
        # A closed adapter class such as HTTP_400/UNLISTED, never a provider
        # message, header, body or credential.
        self.diagnostic = diagnostic
        self.exchange = exchange
        self.answer_diagnostic = answer_diagnostic


@dataclass(frozen=True)
class PairedToolResult:
    """One proposal bound to one runtime call id and one delivered envelope."""

    protocol_call_id: str
    call_id: str
    round_index: int
    tool_name: str
    status: ToolStatus
    reason_codes: tuple[str, ...]
    envelope: Mapping[str, object]
    evidence_keys: tuple[str, ...]
    citations: Mapping[str, str]
    source_calls: int
    gated_in: bool
    payload_bytes: int
    message: Message

    @property
    def envelope_sha256(self) -> str:
        value = self.envelope.get("result_envelope_sha256")
        return value if isinstance(value, str) else ""


@dataclass(frozen=True)
class ModelRequest:
    """What a model adapter may see: trusted policy, data messages and caps."""

    round_index: int
    messages: tuple[Message, ...]
    tool_schemas: Mapping[str, object]
    budget: RunBudget
    paired_results: tuple[PairedToolResult, ...]
    # Adapter-owned provider tool-call metadata from earlier steps, keyed by
    # protocol call id. It is never inferred from untrusted message text.
    assistant_tool_calls: Mapping[str, Mapping[str, object]] = field(
        default_factory=dict
    )

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "assistant_tool_calls", dict(self.assistant_tool_calls)
        )


@dataclass(frozen=True)
class ModelStepResult:
    """Proposals/answer plus the exact provider tool calls to echo later."""

    tool_calls: tuple[ProposedToolCall, ...] = ()
    answer: FinalAnswer | None = None
    assistant_tool_calls: tuple[Mapping[str, object], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "tool_calls", tuple(self.tool_calls))
        object.__setattr__(
            self, "assistant_tool_calls", tuple(self.assistant_tool_calls)
        )


class ModelStep(Protocol):
    """Boundary for the future model adapter; no SDK type appears here."""

    def next_step(self, request: ModelRequest) -> ModelStepResult: ...


@dataclass(frozen=True)
class RunResult:
    """Observable outcome of one loop run, with no raw prompt text stored."""

    stop: StopStatus
    reason_codes: tuple[str, ...]
    detail: str
    answer: FinalAnswer | None
    citation_check: CitationCheck | None
    rounds: int
    calls: int
    paired_results: tuple[PairedToolResult, ...]
    delivered_call_ids: frozenset[str]
    source_calls: int
    elapsed_s: float
    # Closed adapter diagnostic class, if the adapter supplied one. It never
    # contains a raw provider message, header or credential.
    provider_diagnostic: str = ""
    failed_exchange: FailedModelExchange | None = None
    answer_diagnostic: FailedAnswerDiagnostic | None = None


class ToolLoop:
    """Drive proposals through the dispatcher until an explicit stop state."""

    def __init__(
        self,
        *,
        dispatcher: ToolDispatcher,
        model: ModelStep,
        budget: RunBudget | None = None,
        clock: Callable[[], float] | None = None,
        proof_tracker: ProbeProofTracker | None = None,
    ) -> None:
        self._prior: tuple[PairedToolResult, ...] = ()
        self._prior_delivered: frozenset[str] = frozenset()
        self._dispatcher = dispatcher
        self._model = model
        self._budget = budget or RunBudget()
        self._proof_tracker = proof_tracker
        self._clock = clock or time.monotonic
        self._start = 0.0
        self._rounds = 0
        self._calls = 0
        self._paired: list[PairedToolResult] = []
        self._delivered: set[str] = set()
        self._invalid_signatures: set[tuple[str, str, str, str]] = set()
        self._assistant_calls: dict[str, Mapping[str, object]] = {}

    def run(
        self,
        question: str,
        *,
        preloaded: Sequence[ProposedToolCall] = (),
        prior_results: Sequence[PairedToolResult] = (),
        prior_delivered_call_ids: frozenset[str] = frozenset(),
    ) -> RunResult:
        """Run one investigation; preloads precede inference, priors are reuse only.

        ``prior_results`` comes from the session that owns this loop.  It can
        grant the citations it already minted, but it is never re-dispatched,
        re-recorded as a new delivery, or accepted from an alien scope.
        """
        if not isinstance(question, str) or not question.strip():
            raise ValueError("question must be a non-empty string")
        self._prior = tuple(prior_results)
        self._prior_delivered = frozenset(prior_delivered_call_ids)
        seen_prior: set[str] = set()
        for item in self._prior:
            if item.call_id in seen_prior:
                raise ValueError("a prior result appears twice")
            seen_prior.add(item.call_id)
            if item.call_id not in self._prior_delivered:
                raise ValueError("a prior result was not delivered in its session")
            if item.status is not ToolStatus.HIT:
                raise ValueError("only verified prior results can be reused")
            if (
                item.envelope.get("scope_sha256") != self._dispatcher.scope_sha256
                or item.envelope.get("contract_version") != CONTRACT_VERSION
            ):
                raise ValueError("a prior result belongs to a different scope")
        self._start = self._clock()
        self._rounds = 0
        self._calls = 0
        self._paired = []
        self._delivered = set()
        self._invalid_signatures = set()
        self._assistant_calls = {}

        # Preloaded evidence is still a tool result from a separate runtime
        # call id; it enters the conversation as untrusted data, not policy.
        for index, proposal in enumerate(preloaded, start=1):
            if self._timed_out():
                return self._finish(StopStatus.ERROR, (ReasonCode.TIMEOUT,), "TIMEOUT")
            if self._calls >= self._budget.max_tool_calls:
                return self._budget_stop("CALL_LIMIT")
            protocol_id = proposal.proposal_id or f"preload-{index}"
            invalid = self._check_protocol_id(protocol_id)
            if invalid is not None:
                return self._finish(StopStatus.ERROR, (), invalid)
            paired = self._pair(proposal, protocol_id, round_index=0)
            stop = self._stop_for_result(paired, proposal, protocol_id)
            if stop is not None:
                return stop
            self._delivered.add(paired.call_id)

        messages = list(self._dispatcher.build_conversation(question))
        while True:
            if self._timed_out():
                return self._finish(StopStatus.ERROR, (ReasonCode.TIMEOUT,), "TIMEOUT")
            if self._rounds >= self._budget.max_rounds:
                return self._budget_stop("ROUND_LIMIT")

            request = ModelRequest(
                round_index=self._rounds,
                messages=tuple(messages),
                tool_schemas=self._dispatcher.tool_schemas(),
                budget=self._budget,
                paired_results=self._prior + tuple(self._paired),
                assistant_tool_calls=dict(self._assistant_calls),
            )
            try:
                step = self._model.next_step(request)
            except ModelStepFailed as error:
                return self._finish(
                    StopStatus.ERROR,
                    (),
                    error.label,
                    diagnostic=error.diagnostic,
                    failed_exchange=error.exchange,
                    answer_diagnostic=error.answer_diagnostic,
                )
            invalid = self._register_assistant_calls(step)
            if invalid is not None:
                return self._finish(StopStatus.ERROR, (), invalid)
            self._rounds += 1

            if step.answer is not None:
                if step.tool_calls:
                    return self._finish(StopStatus.ERROR, (), "MIXED_STEP")
                check = self._check_answer(step.answer)
                if self._proof_tracker is not None:
                    self._proof_tracker.observe_answer(
                        step.answer, citation_passed=check.passed
                    )
                if not check.passed:
                    reasons = tuple(
                        dict.fromkeys(item.reason for item in check.findings)
                    )
                    return self._finish(
                        StopStatus.CITATION_REJECTED,
                        reasons,
                        "CITATION_CHECK_FAILED",
                        check=check,
                    )
                return self._finish(
                    StopStatus.COMPLETED,
                    (),
                    "COMPLETED",
                    answer=step.answer,
                    check=check,
                )
            if not step.tool_calls:
                return self._finish(StopStatus.ERROR, (), "EMPTY_STEP")

            for proposal in step.tool_calls:
                if self._timed_out():
                    return self._finish(
                        StopStatus.ERROR, (ReasonCode.TIMEOUT,), "TIMEOUT"
                    )
                if self._calls >= self._budget.max_tool_calls:
                    return self._budget_stop("CALL_LIMIT")
                protocol_id = proposal.proposal_id
                if protocol_id is None:
                    return self._finish(StopStatus.ERROR, (), "MISSING_PROTOCOL_ID")
                invalid = self._check_protocol_id(protocol_id)
                if invalid is not None:
                    return self._finish(StopStatus.ERROR, (), invalid)
                paired = self._pair(proposal, protocol_id, round_index=self._rounds - 1)
                stop = self._stop_for_result(paired, proposal, protocol_id)
                if stop is not None:
                    if self._proof_tracker is not None:
                        self._proof_tracker.observe_call(
                            proposal,
                            paired,
                            request.messages,
                            delivered=False,
                        )
                    return stop
                # Even a denied proposal receives its error result on the same
                # call, so the model can correct it; no fabricated result exists.
                self._delivered.add(paired.call_id)
                if self._proof_tracker is not None:
                    self._proof_tracker.observe_call(
                        proposal,
                        paired,
                        request.messages,
                        delivered=paired.call_id in self._delivered,
                    )
                messages.append(paired.message)

    def _timed_out(self) -> bool:
        return self._clock() - self._start >= self._budget.wall_clock_timeout_s

    def _register_assistant_calls(self, step: ModelStepResult) -> str | None:
        """Bind adapter-owned tool-call metadata to this round's proposals.

        A step without metadata stays usable for scripted transports. If
        metadata is present it must match the proposals one-to-one, so a
        forged or stale call cannot gain tool authority in the next turn.
        """
        calls = tuple(step.assistant_tool_calls)
        if not calls:
            return None
        if step.answer is not None or len(calls) != len(step.tool_calls):
            return "ASSISTANT_CALL_MISMATCH"
        ids: set[str] = set()
        for call in calls:
            if not isinstance(call, Mapping):
                return "INVALID_ASSISTANT_TOOL_CALL"
            call_id = call.get("id")
            if not isinstance(call_id, str) or not call_id or call_id in ids:
                return "INVALID_ASSISTANT_TOOL_CALL"
            if call_id in self._assistant_calls:
                return "DUPLICATE_TOOL_CALL_ID"
            ids.add(call_id)
        if ids != {proposal.proposal_id for proposal in step.tool_calls}:
            return "ASSISTANT_CALL_MISMATCH"
        self._assistant_calls.update({str(call["id"]): call for call in calls})
        return None

    def _check_protocol_id(self, protocol_id: str) -> str | None:
        if _PROTOCOL_ID.fullmatch(protocol_id) is None:
            return "INVALID_PROTOCOL_ID"
        if protocol_id.startswith(_RESERVED_PREFIXES):
            return "RESERVED_PROTOCOL_ID"
        return None

    def _pair(
        self, proposal: ProposedToolCall, protocol_id: str, *, round_index: int
    ) -> PairedToolResult:
        """Dispatch one proposal and bind both ids to the resulting envelope."""
        result = self._dispatcher.dispatch(proposal)
        envelope = dict(result.envelope)
        content = canonical_json(envelope)
        paired = PairedToolResult(
            protocol_call_id=protocol_id,
            call_id=result.call_id,
            round_index=round_index,
            tool_name=result.tool_name,
            status=result.status,
            reason_codes=result.reason_codes,
            envelope=envelope,
            evidence_keys=result.evidence_keys,
            citations=dict(result.citations),
            source_calls=result.source_calls,
            gated_in=result.gated_in,
            payload_bytes=len(content.encode("utf-8")),
            message=UntrustedContent(content, "TOOL").as_message(
                call_id=result.call_id
            ),
        )
        self._paired.append(paired)
        self._calls += 1
        return paired

    def _stop_for_result(
        self,
        paired: PairedToolResult,
        proposal: ProposedToolCall,
        protocol_id: str,
    ) -> RunResult | None:
        """End early on a stop-worthy result before another inference or read."""
        codes = set(paired.reason_codes)
        if ReasonCode.BUDGET_EXHAUSTED.value in codes:
            return self._budget_stop("CALL_LIMIT")
        if ReasonCode.NATIVE_GUARD_FAILED.value in codes:
            return self._finish(
                StopStatus.GUARD_FAILED,
                (ReasonCode.NATIVE_GUARD_FAILED,),
                "NATIVE_GUARD",
            )
        if paired.payload_bytes > self._budget.max_payload_bytes:
            return self._budget_stop("PAYLOAD_LIMIT")
        if not paired.gated_in:
            error_class = str(paired.envelope.get("error_class") or "")
            signature = (
                proposal.tool_name,
                canonical_json(proposal.arguments),
                error_class,
                protocol_id if error_class == "DUPLICATE_CALL_ID" else "",
            )
            if signature in self._invalid_signatures:
                return self._finish(
                    StopStatus.ERROR,
                    (ReasonCode.ARGS_INVALID,),
                    "REPEATED_INVALID_CALL",
                )
            self._invalid_signatures.add(signature)
        return None

    def _check_answer(self, answer: FinalAnswer) -> CitationCheck:
        return check_answer(
            scope_sha256=self._dispatcher.scope_sha256,
            results=self._prior + tuple(self._paired),
            delivered_call_ids=frozenset(self._delivered) | self._prior_delivered,
            answer=answer,
        )

    def _budget_stop(self, detail: str) -> RunResult:
        return self._finish(
            StopStatus.BUDGET_EXHAUSTED,
            (ReasonCode.BUDGET_EXHAUSTED,),
            detail,
        )

    def _finish(
        self,
        stop: StopStatus,
        reason_codes: Sequence[ReasonCode] = (),
        detail: str = "",
        *,
        answer: FinalAnswer | None = None,
        check: CitationCheck | None = None,
        diagnostic: str = "",
        failed_exchange: FailedModelExchange | None = None,
        answer_diagnostic: FailedAnswerDiagnostic | None = None,
    ) -> RunResult:
        return RunResult(
            stop=stop,
            reason_codes=tuple(code.value for code in reason_codes),
            detail=detail,
            answer=answer,
            citation_check=check,
            rounds=self._rounds,
            calls=self._calls,
            paired_results=self._prior + tuple(self._paired),
            delivered_call_ids=frozenset(self._delivered) | self._prior_delivered,
            source_calls=self._dispatcher.source_calls,
            elapsed_s=max(0.0, self._clock() - self._start),
            provider_diagnostic=diagnostic,
            answer_diagnostic=answer_diagnostic,
            failed_exchange=failed_exchange,
        )
