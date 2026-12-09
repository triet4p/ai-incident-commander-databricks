"""Deterministic checks for context delivery strategies and session follow-up.

The scripted step below is a fixture, not a model adapter or a live probe.  It
uses synthetic inline documents and Gold rows only: no network, Databricks,
secret, private case, evaluator label or persistent memory is involved.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Protocol

import pytest

from incident_investigation import (
    Channel,
    Claim,
    ContextMode,
    FinalAnswer,
    FixtureRetrievalSource,
    FixtureTimelineSource,
    InvestigationScope,
    InvestigationSession,
    ModelRequest,
    ModelStepResult,
    ProposedToolCall,
    RunBudget,
    SessionEvidenceRejected,
    StopStatus,
    ToolDispatcher,
)
from incident_investigation.retrieval_tool import (
    SearchReadConfig,
    _engine_config_sha256,
)
from synthetic_incidents.retrieval_baseline import RANKING_CONFIG_SHA256
from synthetic_incidents.retrieval_chunking import ChunkConfig
from synthetic_incidents.retrieval_snapshot import SnapshotSelector, read_snapshot

BATCH = "batch-demo-01"
MANIFEST = "retrieval-v1"
CUTOFF = "2030-04-15T14:20:00Z"
CREATED = datetime(2030, 4, 15, 15, 0, tzinfo=UTC)


class Step(Protocol):
    """The model boundary used by these transcript fixtures."""

    def next_step(self, request: ModelRequest) -> ModelStepResult: ...


class ScriptedModel:
    """A fixed transcript that records every request it was given."""

    def __init__(
        self, steps: Sequence[Callable[[ModelRequest], ModelStepResult]]
    ) -> None:
        self._steps = tuple(steps)
        self.requests: list[ModelRequest] = []

    def next_step(self, request: ModelRequest) -> ModelStepResult:
        self.requests.append(request)
        if len(self.requests) > len(self._steps):
            raise AssertionError("scripted model was called after its transcript ended")
        return self._steps[len(self.requests) - 1](request)


def _document(
    *,
    document_id: str,
    version: int,
    body: bytes,
    topic: str = "checkout",
) -> dict[str, object]:
    digest = hashlib.sha256(body).hexdigest()
    return {
        "document_id": document_id,
        "document_version": version,
        "manifest_version": MANIFEST,
        "source_version": 1,
        "topic": topic,
        "service_id": "checkout-api",
        "document_kind": "RUNBOOK",
        "valid_from_utc": "2030-03-01T00:00:00Z",
        "valid_to_utc": None,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": f"rec_{document_id}_{version}",
        "source_batch_id": BATCH,
        "payload_sha256": "a" * 64,
        "source_available_at_utc": "2030-04-01T00:00:00Z",
        "contract_version": "incident-contract-v1",
        "generator_version": "synthetic-generator-v1",
        "seed": 42,
        "ingested_at_utc": "2030-04-15T13:55:00Z",
        "uri": f"/Volumes/ai_incident_commander/bronze_layer/incident_corpus/{document_id}-v{version}-s1-{digest}.md",
    }


RUNBOOK = b"# Checkout API runbook\nCompare latency with payments-db.\n"
LATENCY = b"# Latency note\nInvestigate payments-db latency.\n"
PAIRS = (
    (_document(document_id="doc-checkout-runbook", version=3, body=RUNBOOK), RUNBOOK),
    (
        _document(
            document_id="doc-latency-note", version=1, body=LATENCY, topic="latency"
        ),
        LATENCY,
    ),
)
CONFLICT_A = b"# Checkout runbook A\nCompare latency with payments-db.\n"
CONFLICT_B = b"# Checkout runbook B\nCheck the alert transition first.\n"
CONFLICT_PAIRS = (
    (
        _document(document_id="doc-conflict", version=2, body=CONFLICT_A),
        CONFLICT_A,
    ),
    (
        _document(document_id="doc-conflict", version=1, body=CONFLICT_B),
        CONFLICT_B,
    ),
)


def _snapshot_sha(pairs: Sequence[tuple[dict[str, object], bytes]]) -> str:
    files = {str(row["uri"]): body for row, body in pairs}
    return read_snapshot(
        SnapshotSelector(BATCH, MANIFEST),
        [row for row, _ in pairs],
        files.__getitem__,
    ).snapshot_sha256


def _scope(**changes: object) -> InvestigationScope:
    values: dict[str, object] = {
        "investigation_id": "inv-01",
        "incident_id": "inc-demo-01",
        "environment_id": "prod-eu1",
        "affected_service_id": "checkout-api",
        "service_scope": ["checkout-api", "payments-db"],
        "window_start_utc": "2030-04-15T14:00:00Z",
        "window_end_utc": "2030-04-15T14:30:00Z",
        "diagnostic_cutoff_utc": CUTOFF,
        "batch_id": BATCH,
        "manifest_version": MANIFEST,
        "retrieval_snapshot_sha256": _snapshot_sha(PAIRS),
        "retrieval_engine": {
            "schema": "retrieval-engine-v1",
            "kind": "LOCAL_CHUNK",
            "id": "local-lexical-chunk-v1",
            "config_sha256": _engine_config_sha256(ChunkConfig()),
        },
        "unit_config_sha256": ChunkConfig().unit_config_sha256,
        "ranking_config_sha256": RANKING_CONFIG_SHA256,
        "validity_policy": "CURRENT_AT_AS_OF",
        "native_retrieval": False,
    }
    values.update(changes)
    return InvestigationScope.from_mapping(values)


def _dispatcher(
    *,
    scope: InvestigationScope | None = None,
    pairs: Sequence[tuple[dict[str, object], bytes]] = PAIRS,
) -> ToolDispatcher:
    rows = [row for row, _ in pairs]
    files = {str(row["uri"]): body for row, body in pairs}
    return ToolDispatcher(
        scope=scope or _scope(),
        timeline_source=FixtureTimelineSource(()),
        retrieval_source=FixtureRetrievalSource(rows, files),
        search_config=SearchReadConfig(),
        now=lambda: CREATED,
    )


def _search(**changes: object) -> ProposedToolCall:
    args: dict[str, object] = {
        "query_text": "checkout runbook",
        "k": 2,
        "topic": "checkout",
    }
    args.update(changes)
    return ProposedToolCall("search_evidence", args, proposal_id="proto.search")


def _citations(request: ModelRequest) -> tuple[str, ...]:
    return tuple(
        citation
        for paired in request.paired_results
        for citation in paired.citations.values()
    )


def _answer(request: ModelRequest) -> ModelStepResult:
    citation = _citations(request)[0]
    return ModelStepResult(
        answer=FinalAnswer(observed=(Claim("runbook covers checkout", (citation,)),))
    )


def _answer_all(request: ModelRequest) -> ModelStepResult:
    return ModelStepResult(
        answer=FinalAnswer(
            observed=(Claim("runbook covers checkout", _citations(request)),)
        )
    )


def _tool_bodies(request: ModelRequest) -> tuple[str, ...]:
    return tuple(
        message.content
        for message in request.messages
        if message.channel is Channel.TOOL
    )


def _session(
    *,
    dispatcher: ToolDispatcher,
    model: Step,
    scope: InvestigationScope | None = None,
    strategy: ContextMode = ContextMode.ON_DEMAND,
    budget: RunBudget | None = None,
    preload: Sequence[ProposedToolCall] = (),
    session_id: str = "sess-01",
) -> InvestigationSession:
    return InvestigationSession(
        session_id=session_id,
        scope=scope or _scope(),
        dispatcher=dispatcher,
        model=model,
        strategy=strategy,
        budget=budget,
        preload_plan=preload,
    )


def test_preloaded_evidence_is_delivered_before_the_first_inference() -> None:
    dispatcher = _dispatcher()
    model = ScriptedModel([_answer])
    session = _session(
        dispatcher=dispatcher,
        model=model,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )

    turn = session.ask("What does the runbook say?")

    assert turn.run.stop is StopStatus.COMPLETED
    assert len(model.requests) == 1
    bodies = _tool_bodies(model.requests[0])
    evidence_key = turn.deliveries[0].evidence_keys[0]
    assert len(bodies) == 1 and evidence_key in bodies[0]
    assert turn.deliveries[0].strategy is ContextMode.PRELOADED
    assert turn.deliveries[0].citable
    assert turn.deliveries[0].caps == session.caps
    assert turn.deliveries[0].limits_applied == dict(
        turn.run.paired_results[0].envelope["limits"]  # type: ignore[index]
    )


def test_on_demand_first_request_has_no_retrieval_body() -> None:
    dispatcher = _dispatcher()
    model = ScriptedModel(
        [
            lambda request: ModelStepResult(tool_calls=(_search(),)),
            _answer,
        ]
    )
    session = _session(dispatcher=dispatcher, model=model)

    turn = session.ask("What does the runbook say?")

    assert _tool_bodies(model.requests[0]) == ()
    assert model.requests[0].paired_results == ()
    assert len(_tool_bodies(model.requests[1])) == 1
    assert turn.run.stop is StopStatus.COMPLETED
    assert turn.deliveries[0].strategy is ContextMode.ON_DEMAND


def test_both_strategies_share_the_evidence_contract_and_caps() -> None:
    preloaded_model = ScriptedModel([_answer])
    preloaded = _session(
        dispatcher=_dispatcher(),
        model=preloaded_model,
        session_id="sess-pre",
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    demand_model = ScriptedModel(
        [lambda request: ModelStepResult(tool_calls=(_search(),)), _answer]
    )
    on_demand = _session(
        dispatcher=_dispatcher(),
        model=demand_model,
        session_id="sess-demand",
    )

    loaded_delivery = preloaded.ask("What does the runbook say?").deliveries[0]
    demand_delivery = on_demand.ask("What does the runbook say?").deliveries[0]

    assert loaded_delivery.scope_sha256 == demand_delivery.scope_sha256
    assert loaded_delivery.evidence_keys == demand_delivery.evidence_keys
    assert loaded_delivery.status == demand_delivery.status == "HIT"
    assert loaded_delivery.as_of_utc == demand_delivery.as_of_utc == CUTOFF
    assert loaded_delivery.caps.mapping() == demand_delivery.caps.mapping()
    assert loaded_delivery.limits_applied == demand_delivery.limits_applied
    assert loaded_delivery.citable and demand_delivery.citable


def test_follow_up_reuses_eligible_evidence_without_another_source_read() -> None:
    dispatcher = _dispatcher()
    model = ScriptedModel([_answer, _answer])
    session = _session(
        dispatcher=dispatcher,
        model=model,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    first = session.ask("What does the runbook say?")
    citation = session.eligible_citations()[0]
    reads = dispatcher.source_calls

    follow_up = session.follow_up("Does that still hold?", reuse=(citation,))

    assert follow_up.run.stop is StopStatus.COMPLETED
    assert follow_up.run.calls == 0
    assert dispatcher.source_calls == reads
    assert follow_up.deliveries == ()
    assert follow_up.reused_call_ids == frozenset({first.deliveries[0].call_id})
    assert _citations(model.requests[1]) == (citation,)
    assert len(session.deliveries) == 1


def test_follow_up_can_add_a_call_and_records_each_turn_separately() -> None:
    dispatcher = _dispatcher()
    model = ScriptedModel(
        [
            _answer,
            lambda request: ModelStepResult(
                tool_calls=(
                    ProposedToolCall(
                        "search_evidence",
                        {"query_text": "latency note", "k": 2, "topic": "latency"},
                        proposal_id="follow.search",
                    ),
                )
            ),
            _answer_all,
        ]
    )
    session = _session(
        dispatcher=dispatcher,
        model=model,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    session.ask("What does the runbook say?")
    reads = dispatcher.source_calls

    follow_up = session.follow_up("Check the latency note too.")

    assert follow_up.run.stop is StopStatus.COMPLETED
    assert dispatcher.source_calls > reads
    assert [turn.index for turn in session.turns] == [0, 1]
    assert [item.turn_index for item in session.deliveries] == [0, 1]
    assert all(item.strategy is ContextMode.PRELOADED for item in session.deliveries)
    assert all(item.caps == session.caps for item in session.deliveries)
    assert len(_citations(model.requests[2])) == 2


def test_follow_up_repeating_the_same_search_completes() -> None:
    dispatcher = _dispatcher()
    repeat = ProposedToolCall(
        "search_evidence",
        {"query_text": "checkout runbook", "k": 2, "topic": "checkout"},
        proposal_id="follow.repeat",
    )
    model = ScriptedModel(
        [
            _answer,
            lambda request: ModelStepResult(tool_calls=(repeat,)),
            _answer,
        ]
    )
    session = _session(
        dispatcher=dispatcher,
        model=model,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    first = session.ask("What does the runbook say?")

    follow_up = session.follow_up("And is that still the same runbook?")

    assert follow_up.run.stop is StopStatus.COMPLETED
    follow_deliveries = [d for d in session.deliveries if d.turn_index == 1]
    assert len(follow_deliveries) == 1
    assert follow_deliveries[0].call_id != first.deliveries[0].call_id
    assert follow_deliveries[0].evidence_keys == first.deliveries[0].evidence_keys


def test_follow_up_rejects_a_citation_from_another_session() -> None:
    source_model = ScriptedModel([_answer])
    source = _session(
        dispatcher=_dispatcher(),
        model=source_model,
        session_id="sess-source",
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    source.ask("What does the runbook say?")
    citation = source.eligible_citations()[0]
    other_scope = _scope(investigation_id="inv-other")
    other_model = ScriptedModel([_answer])
    other = _session(
        dispatcher=_dispatcher(scope=other_scope),
        model=other_model,
        scope=other_scope,
        session_id="sess-other",
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    other.ask("What does the runbook say?")
    with pytest.raises(SessionEvidenceRejected) as raised:
        other.follow_up("Use the earlier note.", reuse=(citation,))

    assert raised.value.code == "CITATION_OUT_OF_SESSION"
    assert len(other_model.requests) == 1
    assert other_scope.scope_sha256 != source.scope_sha256


@pytest.mark.parametrize(
    "changes",
    [{"incident_id": "inc-other"}, {"diagnostic_cutoff_utc": "2030-04-15T14:10:00Z"}],
)
def test_follow_up_rejects_a_citation_from_another_scope(
    changes: dict[str, object],
) -> None:
    source_model = ScriptedModel([_answer])
    source = _session(
        dispatcher=_dispatcher(),
        model=source_model,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    source.ask("What does the runbook say?")
    citation = source.eligible_citations()[0]

    foreign_scope = _scope(**changes)
    foreign_model = ScriptedModel([_answer])
    foreign = _session(
        dispatcher=_dispatcher(scope=foreign_scope),
        model=foreign_model,
        scope=foreign_scope,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )
    foreign.ask("What does the runbook say?")

    with pytest.raises(SessionEvidenceRejected) as raised:
        foreign.follow_up("Use the earlier note.", reuse=(citation,))

    assert raised.value.code == "CITATION_OUT_OF_SESSION"
    assert len(foreign_model.requests) == 1


def test_unverified_delivery_is_recorded_but_never_reusable() -> None:
    conflict_scope = _scope(
        retrieval_snapshot_sha256=_snapshot_sha(CONFLICT_PAIRS),
    )
    dispatcher = _dispatcher(scope=conflict_scope, pairs=CONFLICT_PAIRS)
    fabricated = "cit1_" + "0" * 64
    model = ScriptedModel(
        [
            lambda request: ModelStepResult(
                answer=FinalAnswer(
                    observed=(Claim("unsupported cause", (fabricated,)),)
                )
            )
        ]
    )
    session = _session(
        dispatcher=dispatcher,
        model=model,
        scope=conflict_scope,
        strategy=ContextMode.PRELOADED,
        preload=(_search(),),
    )

    turn = session.ask("What caused the alert?")

    assert turn.run.stop is StopStatus.CITATION_REJECTED
    assert turn.deliveries[0].status == "PARTIAL"
    assert not turn.deliveries[0].citable
    assert turn.deliveries[0].citations == ()
    assert session.eligible_citations() == ()
    with pytest.raises(SessionEvidenceRejected) as raised:
        session.follow_up("Repeat the claim.", reuse=(fabricated,))
    assert raised.value.code == "CITATION_OUT_OF_SESSION"


@pytest.mark.parametrize("strategy", list(ContextMode))
def test_payload_cap_is_shared_and_blocks_delivery(strategy: ContextMode) -> None:
    budget = RunBudget(max_payload_bytes=128)
    dispatcher = _dispatcher()
    if strategy is ContextMode.PRELOADED:
        model = ScriptedModel([])
        preload = (
            ProposedToolCall("read_incident_timeline", {}, proposal_id="pre.timeline"),
        )
    else:
        model = ScriptedModel(
            [
                lambda request: ModelStepResult(
                    tool_calls=(
                        ProposedToolCall(
                            "read_incident_timeline",
                            {},
                            proposal_id="proto.timeline",
                        ),
                    )
                )
            ]
        )
        preload = ()
    session = _session(
        dispatcher=dispatcher,
        model=model,
        strategy=strategy,
        budget=budget,
        preload=preload,
    )

    turn = session.ask("Read the timeline.")

    assert turn.run.stop is StopStatus.BUDGET_EXHAUSTED
    assert turn.run.detail == "PAYLOAD_LIMIT"
    assert len(turn.deliveries) == 1
    delivery = turn.deliveries[0]
    assert delivery.strategy is strategy
    assert not delivery.delivered and not delivery.citable
    assert delivery.caps == session.caps
    assert delivery.caps.max_payload_bytes == 128


def test_session_rejects_preloading_on_demand_and_a_foreign_dispatcher() -> None:
    scope = _scope()
    dispatcher = _dispatcher(scope=scope)
    model = ScriptedModel([])

    with pytest.raises(ValueError, match="ON_DEMAND"):
        _session(
            dispatcher=dispatcher,
            model=model,
            scope=scope,
            preload=(_search(),),
        )
    with pytest.raises(ValueError, match="frozen scope"):
        _session(
            dispatcher=dispatcher,
            model=model,
            scope=_scope(incident_id="inc-other"),
        )
    assert dispatcher.source_calls == 0
    assert model.requests == []
