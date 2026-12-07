"""One in-memory investigation session with bounded follow-up reuse.

A session owns a frozen scope, one dispatcher, one run budget and a private
delivery ledger.  The first turn may be preloaded or on-demand; later turns can
reuse only evidence that this very session already delivered and verified at
the same scope.  There is no module-level state, disk write or cross-session
memory: a different incident, cutoff or session starts with an empty ledger.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from .context_delivery import ContextCaps, ContextDelivery, DeliveryLedger
from .dispatcher import ToolDispatcher
from .native_context import ContextMode
from .run_budget import RunBudget
from .scope import InvestigationScope
from .tool_loop import (
    ModelStep,
    PairedToolResult,
    ProposedToolCall,
    RunResult,
    ToolLoop,
)
from .probe_proof import ProbeProofTracker


class SessionEvidenceRejected(ValueError):
    """A fixed code for reuse that is not eligible in this session."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class SessionTurn:
    """One turn's observable outcome; the raw question is deliberately not kept."""

    index: int
    strategy: ContextMode
    run: RunResult
    deliveries: tuple[ContextDelivery, ...]
    reused_call_ids: frozenset[str]


class InvestigationSession:
    """Scope-bound multi-turn state that lives only for this object's lifetime."""

    def __init__(
        self,
        *,
        session_id: str,
        scope: InvestigationScope,
        dispatcher: ToolDispatcher,
        model: ModelStep,
        strategy: ContextMode,
        budget: RunBudget | None = None,
        preload_plan: Sequence[ProposedToolCall] = (),
        proof_tracker: ProbeProofTracker | None = None,
    ) -> None:
        if not session_id.strip():
            raise ValueError("session_id must be a non-empty string")
        if dispatcher.scope_sha256 != scope.scope_sha256:
            raise ValueError("the dispatcher must use the session's frozen scope")
        if strategy is ContextMode.ON_DEMAND and preload_plan:
            raise ValueError("ON_DEMAND cannot preload evidence before a call")
        if proof_tracker is not None and strategy is not ContextMode.ON_DEMAND:
            raise ValueError("proof tracking requires ON_DEMAND context")
        self._session_id = session_id
        self._scope = scope
        self._dispatcher = dispatcher
        self._model = model
        self._strategy = strategy
        self._budget = budget or RunBudget()
        self._preload = tuple(preload_plan)
        self._caps = ContextCaps.from_budget(self._budget)
        self._ledger = DeliveryLedger(
            session_id=session_id,
            scope_sha256=scope.scope_sha256,
            caps=self._caps,
        )
        self._proof_tracker = proof_tracker
        self._turns: list[SessionTurn] = []

    @property
    def session_id(self) -> str:
        return self._session_id

    @property
    def scope_sha256(self) -> str:
        return self._scope.scope_sha256

    @property
    def strategy(self) -> ContextMode:
        return self._strategy

    @property
    def caps(self) -> ContextCaps:
        return self._caps

    @property
    def turns(self) -> tuple[SessionTurn, ...]:
        return tuple(self._turns)

    @property
    def deliveries(self) -> tuple[ContextDelivery, ...]:
        return self._ledger.records

    def eligible_citations(self) -> tuple[str, ...]:
        """Citations this session may pass to a follow-up under its frozen scope."""
        return tuple(
            citation
            for delivery in self._ledger.eligible()
            for _, citation in delivery.citations
        )

    def ask(self, question: str) -> SessionTurn:
        """Run the first turn, dispatching preloaded calls before inference."""
        if self._turns:
            raise ValueError("use follow_up for later turns of one session")
        preloaded = self._preload if self._strategy is ContextMode.PRELOADED else ()
        return self._run_turn(question, preloaded=preloaded)

    def follow_up(self, question: str, *, reuse: Sequence[str] = ()) -> SessionTurn:
        """Run another turn, carrying only verified evidence from this session.

        An empty ``reuse`` carries all eligible evidence.  A named citation must
        resolve in this session's ledger; an alien, unknown or unverified id is
        rejected before any model step or source read.
        """
        if not self._turns:
            raise ValueError("follow_up requires a completed first turn")
        requested = tuple(reuse)
        if len(set(requested)) != len(requested):
            raise SessionEvidenceRejected("DUPLICATE_REUSE_CITATION")
        if requested:
            records = []
            for citation in requested:
                record = self._ledger.for_citation(citation)
                if record is None:
                    raise SessionEvidenceRejected("CITATION_OUT_OF_SESSION")
                records.append(record)
        else:
            records = list(self._ledger.eligible())
        call_ids = frozenset(record.call_id for record in records)

        # Prior results are looked up in this session's own recorded turns, so
        # a result minted elsewhere cannot be injected through an argument.
        prior: list[PairedToolResult] = []
        seen: set[str] = set()
        for turn in self._turns:
            for paired in turn.run.paired_results:
                if paired.call_id in call_ids and paired.call_id not in seen:
                    seen.add(paired.call_id)
                    prior.append(paired)
        if len(seen) != len(call_ids):
            raise SessionEvidenceRejected("PRIOR_RESULT_MISSING")
        return self._run_turn(
            question,
            prior_results=tuple(prior),
            prior_delivered_call_ids=call_ids,
        )

    def _run_turn(
        self,
        question: str,
        *,
        preloaded: Sequence[ProposedToolCall] = (),
        prior_results: Sequence[PairedToolResult] = (),
        prior_delivered_call_ids: frozenset[str] = frozenset(),
    ) -> SessionTurn:
        loop = ToolLoop(
            dispatcher=self._dispatcher,
            model=self._model,
            budget=self._budget,
            proof_tracker=self._proof_tracker,
        )
        run = loop.run(
            question,
            preloaded=preloaded,
            prior_results=prior_results,
            prior_delivered_call_ids=prior_delivered_call_ids,
        )
        # A call blocked by the payload cap is recorded for the trace but was
        # never delivered to the model, so it cannot grant a citation.
        deliveries = tuple(
            self._ledger.record(
                result,
                strategy=self._strategy,
                turn_index=len(self._turns),
                delivered_call_ids=run.delivered_call_ids,
            )
            for result in run.paired_results
            if result.call_id not in prior_delivered_call_ids
        )
        turn = SessionTurn(
            index=len(self._turns),
            strategy=self._strategy,
            run=run,
            deliveries=deliveries,
            reused_call_ids=prior_delivered_call_ids,
        )
        self._turns.append(turn)
        return turn
