"""Deterministic checks for allowlisted trace projection and export controls.

The stub session holds real tool-loop and delivery data classes, so links are
checked against the same shapes the runtime produces.  Sentinels below are
harmless synthetic text: no real secret, private case, label or ground truth is
used.  No model, network, Databricks or file sink is touched.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import pytest

from incident_investigation import (
    CitationCheck,
    Claim,
    ContextCaps,
    ContextDelivery,
    ContextMode,
    ExportPermit,
    ExportRejected,
    FinalAnswer,
    GrantedEvidence,
    InMemoryTraceSink,
    InvestigationScope,
    Message,
    PairedToolResult,
    ReasonCode,
    RunBudget,
    RunResult,
    SessionTurn,
    StopStatus,
    ToolStatus,
    TraceInputs,
    TraceRecorder,
    TraceRejected,
    TraceSession,
    build_trace_record,
)
from incident_investigation.runtime_policy import Channel

PROMPT = "SYNTHETIC_SENTINEL_PROMPT"
EVIDENCE = "SYNTHETIC_SENTINEL_EVIDENCE_BODY"
SECRET = "SYNTHETIC_SENTINEL_SECRET_HEADER"
COT = "SYNTHETIC_SENTINEL_CHAIN_OF_THOUGHT"
LABEL = "SYNTHETIC_SENTINEL_GROUND_TRUTH_LABEL"
SENTINELS = (PROMPT, EVIDENCE, SECRET, COT, LABEL)

KEY = "obs1_" + "a" * 64
CITATION = "cit1_" + "b" * 64
ENVELOPE = "env1_" + "c" * 64
CALL = "call-inv-01-001"
RUN = "run-demo-01"
CUTOFF = "2030-04-15T14:20:00Z"

BUDGET = RunBudget(
    max_rounds=4, max_tool_calls=6, max_payload_bytes=65_536, wall_clock_timeout_s=30.0
)


@dataclass(frozen=True)
class StubSession:
    """Structural stand-in for a session; only its read-only view is used."""

    session_id: str
    scope_sha256: str
    strategy: ContextMode
    caps: ContextCaps
    turns: tuple[SessionTurn, ...]


class ForeignSink:
    """An SDK-style sink that must never receive a trace without approval."""

    sink_id = "sdk-export"

    def __init__(self) -> None:
        self.writes: list[str] = []

    def write(self, line: str) -> None:
        self.writes.append(line)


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
        "batch_id": "batch-demo-01",
        "manifest_version": "retrieval-v1",
        "retrieval_snapshot_sha256": "d" * 64,
        "retrieval_engine": {
            "schema": "retrieval-engine-v1",
            "kind": "LOCAL_CHUNK",
            "id": "local-lexical-chunk-v1",
            "config_sha256": "e" * 64,
        },
        "unit_config_sha256": "f" * 64,
        "ranking_config_sha256": "a" * 64,
        "validity_policy": "CURRENT_AT_AS_OF",
        "native_retrieval": False,
    }
    values.update(changes)
    return InvestigationScope.from_mapping(values)


def _delivery(scope: InvestigationScope, **changes: object) -> ContextDelivery:
    values: dict[str, object] = {
        "session_id": "sess-01",
        "turn_index": 0,
        "strategy": ContextMode.PRELOADED,
        "scope_sha256": scope.scope_sha256,
        "as_of_utc": CUTOFF,
        "call_id": CALL,
        "tool_name": "search_evidence",
        "status": "HIT",
        "envelope_sha256": ENVELOPE,
        "evidence_keys": (KEY,),
        "citations": ((KEY, CITATION),),
        "delivered": True,
        "payload_bytes": 128,
        "caps": ContextCaps.from_budget(BUDGET),
        "limits_applied": {
            "page_size": 50,
            "max_rows_per_call": 50,
            "selected_columns": 6,
            "lookahead_rows": 1,
            "cursor_issued": False,
        },
    }
    values.update(changes)
    return ContextDelivery(**values)  # type: ignore[arg-type]


def _envelope(scope: InvestigationScope) -> dict[str, object]:
    """A raw envelope with bodies and hostile usage keys to prove they are ignored."""
    return {
        "contract_version": "investigation-contract-v1",
        "call_id": CALL,
        "scope_sha256": scope.scope_sha256,
        "as_of_utc": CUTOFF,
        "result_envelope_sha256": ENVELOPE,
        "status": "HIT",
        "evidence": [{"chunk_text": EVIDENCE, "document_body": LABEL}],
        "usage": {
            "rows": 1,
            "bytes": 128,
            "input_tokens": 12,
            "output_tokens": 8,
            SECRET: "should not appear",
        },
        "limits": {"page_size": 50, "cursor_issued": False},
    }


def _paired(scope: InvestigationScope) -> PairedToolResult:
    return PairedToolResult(
        protocol_call_id="proto.search",
        call_id=CALL,
        round_index=0,
        tool_name="search_evidence",
        status=ToolStatus.HIT,
        reason_codes=(),
        envelope=_envelope(scope),
        evidence_keys=(KEY,),
        citations={KEY: CITATION},
        source_calls=1,
        gated_in=True,
        payload_bytes=128,
        message=Message(Channel.TOOL, EVIDENCE, call_id=CALL),
    )


def _run(scope: InvestigationScope, **changes: object) -> RunResult:
    values: dict[str, object] = {
        "stop": StopStatus.COMPLETED,
        "reason_codes": (),
        "detail": "COMPLETED",
        "answer": FinalAnswer(observed=(Claim(PROMPT, (CITATION,)),)),
        "citation_check": CitationCheck(
            passed=True,
            grants={
                CITATION: GrantedEvidence(
                    CITATION, KEY, CALL, ENVELOPE, scope.scope_sha256, "search_evidence"
                )
            },
        ),
        "rounds": 1,
        "calls": 1,
        "paired_results": (_paired(scope),),
        "delivered_call_ids": frozenset({CALL}),
        "source_calls": 1,
        "elapsed_s": 0.25,
    }
    values.update(changes)
    return RunResult(**values)  # type: ignore[arg-type]


def _turns(scope: InvestigationScope) -> tuple[SessionTurn, ...]:
    first = SessionTurn(
        index=0,
        strategy=ContextMode.PRELOADED,
        run=_run(scope),
        deliveries=(_delivery(scope),),
        reused_call_ids=frozenset(),
    )
    follow_up = SessionTurn(
        index=1,
        strategy=ContextMode.PRELOADED,
        run=_run(
            scope,
            answer=FinalAnswer(observed=(Claim(COT, (CITATION,)),)),
            rounds=0,
            calls=0,
            source_calls=0,
            elapsed_s=0.1,
        ),
        deliveries=(),
        reused_call_ids=frozenset({CALL}),
    )
    return (first, follow_up)


def _inputs(**changes: object) -> TraceInputs:
    scope = _scope()
    session: TraceSession = StubSession(
        session_id="sess-01",
        scope_sha256=scope.scope_sha256,
        strategy=ContextMode.PRELOADED,
        caps=ContextCaps.from_budget(BUDGET),
        turns=_turns(scope),
    )
    values: dict[str, object] = {
        "run_id": RUN,
        "session": session,
        "scope": scope,
        "budget": BUDGET,
        "model_adapter_config_id": "adapter-demo-01",
        "usage": {"rows": 1, "bytes": 128, "input_tokens": 12, LABEL: 5},
    }
    values.update(changes)
    return TraceInputs(**values)  # type: ignore[arg-type]


def _approved() -> TraceRecorder:
    sink = InMemoryTraceSink()
    permit = ExportPermit(
        sink_id="in-memory",
        runtime_approved=True,
        sdk_autolog_disabled=True,
        debug_raw_dump_disabled=True,
    )
    return TraceRecorder(sink=sink, permit=permit)


def test_serialized_record_has_only_allowlisted_fields() -> None:
    record = build_trace_record(_inputs())
    value = record.mapping()

    assert set(value) == {
        "schema_version",
        "run_id",
        "investigation_id",
        "session_id",
        "scope_sha256",
        "snapshot",
        "config",
        "timing_s",
        "usage",
        "turns",
        "links",
        "dropped_field_count",
    }
    assert set(value["snapshot"]) == {  # type: ignore[arg-type]
        "batch_id",
        "manifest_version",
        "retrieval_snapshot_sha256",
        "diagnostic_cutoff_utc",
        "window_start_utc",
        "window_end_utc",
        "validity_policy",
        "native_retrieval",
        "unit_config_sha256",
        "ranking_config_sha256",
        "retrieval_engine",
    }
    assert set(value["config"]) == {  # type: ignore[arg-type]
        "context_strategy",
        "max_rounds",
        "max_tool_calls",
        "max_session_tool_calls",
        "max_payload_bytes",
        "wall_clock_timeout_s",
        "model_request_timeout_s",
        "model_adapter_config_id",
    }
    assert set(value["usage"]) == {"rows", "bytes", "input_tokens"}  # type: ignore[arg-type]
    turn = value["turns"][0]  # type: ignore[index]
    assert set(turn) == {  # type: ignore[arg-type]
        "turn_index",
        "strategy",
        "stop",
        "reason_codes",
        "detail",
        "rounds",
        "calls",
        "source_calls",
        "elapsed_s",
        "answer_present",
        "claim_count",
        "citation_passed",
        "finding_count",
        "granted_citations",
        "reused_call_ids",
        "results",
    }
    result = turn["results"][0]  # type: ignore[index]
    assert set(result) == {  # type: ignore[arg-type]
        "call_id",
        "envelope_sha256",
        "status",
        "tool_name",
        "delivered",
        "citable",
        "payload_bytes",
        "evidence_keys",
        "citations",
        "limits_applied",
        "usage",
    }


def test_sensitive_sentinels_never_reach_serialized_json() -> None:
    record = build_trace_record(_inputs())
    text = record.to_json()

    for sentinel in SENTINELS:
        assert sentinel not in text
    assert "chunk_text" not in text and "document_body" not in text
    assert text == build_trace_record(_inputs()).to_json()
    assert record.dropped_field_count >= 2
    result = record.mapping()["turns"][0]["results"][0]  # type: ignore[index]
    assert result["usage"] == {  # type: ignore[index]
        "bytes": 128,
        "input_tokens": 12,
        "output_tokens": 8,
        "rows": 1,
    }
    assert result["citations"] == [  # type: ignore[index]
        {"evidence_key": KEY, "citation_id": CITATION}
    ]


def test_links_join_run_turn_call_result_evidence_and_citation() -> None:
    record = build_trace_record(_inputs())
    links: Sequence[Mapping[str, object]] = record.links
    pairs = {(item["kind"], item["from"], item["to"]) for item in links}

    assert ("RUN_SCOPE", f"run:{RUN}", f"scope:{record.scope_sha256}") in pairs
    assert ("RUN_TURN", f"run:{RUN}", "turn:0") in pairs
    assert ("RUN_TURN", f"run:{RUN}", "turn:1") in pairs
    assert ("TURN_CALL", "turn:0", f"call:{CALL}") in pairs
    assert ("CALL_RESULT", f"call:{CALL}", f"result:{ENVELOPE}") in pairs
    assert ("RESULT_EVIDENCE", f"result:{ENVELOPE}", f"evidence:{KEY}") in pairs
    assert ("EVIDENCE_CITATION", f"evidence:{KEY}", f"citation:{CITATION}") in pairs

    turn = record.mapping()["turns"][0]  # type: ignore[index]
    assert turn["granted_citations"] == [  # type: ignore[index]
        {
            "citation_id": CITATION,
            "evidence_key": KEY,
            "call_id": CALL,
            "envelope_sha256": ENVELOPE,
        }
    ]
    follow_up = record.mapping()["turns"][1]  # type: ignore[index]
    assert follow_up["reused_call_ids"] == [CALL]  # type: ignore[index]
    assert follow_up["results"] == []  # type: ignore[index]


def test_snapshot_config_and_timing_are_pinned() -> None:
    scope = _scope()
    record = build_trace_record(_inputs(scope=scope))
    value = record.mapping()

    assert value["scope_sha256"] == scope.scope_sha256
    assert value["snapshot"]["retrieval_snapshot_sha256"] == "d" * 64  # type: ignore[index]
    assert value["snapshot"]["diagnostic_cutoff_utc"] == CUTOFF  # type: ignore[index]
    assert value["snapshot"]["retrieval_engine"]["config_sha256"] == "e" * 64  # type: ignore[index]
    assert value["config"]["context_strategy"] == "PRELOADED"  # type: ignore[index]
    assert value["config"]["max_rounds"] == 4  # type: ignore[index]
    assert value["timing_s"] == pytest.approx(0.35)
    assert value["usage"] == {"rows": 1, "bytes": 128, "input_tokens": 12}


def test_scope_and_budget_mismatches_fail_closed() -> None:
    with pytest.raises(TraceRejected) as scope_error:
        build_trace_record(_inputs(scope=_scope(investigation_id="inv-02")))
    assert scope_error.value.code == "SCOPE_MISMATCH"

    different = RunBudget(
        max_rounds=5,
        max_tool_calls=6,
        max_payload_bytes=65_536,
        wall_clock_timeout_s=30.0,
    )
    with pytest.raises(TraceRejected) as budget_error:
        build_trace_record(_inputs(budget=different))
    assert budget_error.value.code == "BUDGET_MISMATCH"


def test_malformed_join_identifiers_are_rejected_without_a_record() -> None:
    with pytest.raises(TraceRejected) as run_error:
        build_trace_record(_inputs(run_id=PROMPT))
    assert run_error.value.code == "RUN_ID_INVALID"
    assert PROMPT not in str(run_error.value)

    scope = _scope()
    session: TraceSession = StubSession(
        session_id="sess-01",
        scope_sha256=scope.scope_sha256,
        strategy=ContextMode.PRELOADED,
        caps=ContextCaps.from_budget(BUDGET),
        turns=(
            SessionTurn(
                index=0,
                strategy=ContextMode.PRELOADED,
                run=_run(scope),
                deliveries=(_delivery(scope, call_id=SECRET),),
                reused_call_ids=frozenset(),
            ),
        ),
    )
    with pytest.raises(TraceRejected) as call_error:
        build_trace_record(_inputs(session=session))
    assert call_error.value.code == "CALL_ID_INVALID"
    assert SECRET not in str(call_error.value)


def test_unknown_detail_and_reason_are_redacted_to_fixed_labels() -> None:
    scope = _scope()
    session: TraceSession = StubSession(
        session_id="sess-01",
        scope_sha256=scope.scope_sha256,
        strategy=ContextMode.PRELOADED,
        caps=ContextCaps.from_budget(BUDGET),
        turns=(
            SessionTurn(
                index=0,
                strategy=ContextMode.PRELOADED,
                run=_run(
                    scope,
                    detail=COT,
                    reason_codes=("UNLISTED_REASON", ReasonCode.SCOPE_DENIED.value),
                ),
                deliveries=(_delivery(scope),),
                reused_call_ids=frozenset(),
            ),
        ),
    )
    record = build_trace_record(_inputs(session=session))
    turn = record.mapping()["turns"][0]  # type: ignore[index]

    assert turn["detail"] == "UNLISTED_DETAIL"  # type: ignore[index]
    assert turn["reason_codes"] == ["SCOPE_DENIED"]  # type: ignore[index]
    assert COT not in record.to_json()


def test_export_is_disabled_until_a_matching_permit_and_sink_exist() -> None:
    recorder = TraceRecorder()
    with pytest.raises(ExportRejected) as disabled:
        recorder.record(_inputs())
    assert disabled.value.code == "EXPORT_DISABLED"
    assert recorder.debug_view() == {}

    sink = InMemoryTraceSink()
    with pytest.raises(ExportRejected) as no_permit:
        TraceRecorder(sink=sink)
    assert no_permit.value.code == "SINK_NOT_APPROVED"

    autolog_on = ExportPermit(
        sink_id="in-memory",
        runtime_approved=True,
        sdk_autolog_disabled=False,
        debug_raw_dump_disabled=True,
    )
    with pytest.raises(ExportRejected) as autolog_error:
        TraceRecorder(sink=sink, permit=autolog_on)
    assert autolog_error.value.code == "SINK_NOT_APPROVED"

    foreign = ForeignSink()
    permit = ExportPermit(
        sink_id="in-memory",
        runtime_approved=True,
        sdk_autolog_disabled=True,
        debug_raw_dump_disabled=True,
    )
    with pytest.raises(ExportRejected) as foreign_error:
        TraceRecorder(sink=foreign, permit=permit)
    assert foreign_error.value.code == "SINK_NOT_APPROVED"
    assert sink.lines == () and foreign.writes == []


def test_approved_recorder_writes_only_filtered_json() -> None:
    recorder = _approved()
    record = recorder.record(_inputs())
    sink_lines: tuple[str, ...] = recorder._sink.lines  # type: ignore[union-attr]

    assert len(sink_lines) == 1
    assert json.loads(sink_lines[0]) == record.mapping()
    assert recorder.debug_view() == record.mapping()
    for sentinel in SENTINELS:
        assert sentinel not in sink_lines[0]
