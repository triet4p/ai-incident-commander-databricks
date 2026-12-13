"""Checks for the three-way history projection and its rubric scoring.

All results are inline fakes: no model, source, Databricks or secret is
involved.  The contract under test is that FULL/TRIM/COMPACT are three
distinct, order-stable views of one prefix, that a summarized reference
grants nothing, and that scoring fails closed on cited-but-ungranted refs.
"""

from __future__ import annotations

import pytest

from incident_investigation import (
    Channel,
    HistoryGroup,
    HistoryMode,
    Message,
    ModeEvidence,
    ModelRequest,
    PairedToolResult,
    ProjectionRejected,
    RunBudget,
    ToolStatus,
    measure_model_request,
    project_history,
    score_mode_evidence,
)
from synthetic_incidents.serialization import canonical_json

CIT_A = "cit1_" + "a" * 64
CIT_B = "cit1_" + "b" * 64
CIT_C = "cit1_" + "c" * 64
CIT_ALIEN = "cit1_" + "9" * 64
ENV = "env1_" + "e" * 64


def _result(
    call_id: str,
    *,
    tool: str = "read_incident_timeline",
    status: ToolStatus = ToolStatus.HIT,
    evidence: tuple[str, ...] = (),
    citations: dict[str, str] | None = None,
) -> PairedToolResult:
    content = canonical_json({"call_id": call_id, "status": status.value})
    return PairedToolResult(
        protocol_call_id=f"proto-{call_id}",
        call_id=call_id,
        round_index=0,
        tool_name=tool,
        status=status,
        reason_codes=(),
        envelope={"call_id": call_id, "result_envelope_sha256": ENV},
        evidence_keys=evidence,
        citations=dict(citations or {}),
        source_calls=1,
        gated_in=status is ToolStatus.HIT,
        payload_bytes=len(content.encode("utf-8")),
        message=Message(Channel.TOOL, content, call_id=call_id),
    )


def _groups() -> tuple[HistoryGroup, ...]:
    return (
        HistoryGroup(
            "early-alert",
            (
                _result(
                    "call-1",
                    evidence=("obs1_early",),
                    citations={"obs1_early": CIT_A},
                ),
                _result(
                    "call-2",
                    tool="search_evidence",
                    evidence=("unit_old",),
                    citations={"unit_old": CIT_B},
                ),
            ),
        ),
        HistoryGroup(
            "noise-conflict",
            (
                _result(
                    "call-3",
                    status=ToolStatus.EMPTY,
                    evidence=(),
                ),
            ),
        ),
        HistoryGroup(
            "recent",
            (
                _result(
                    "call-4",
                    evidence=("obs1_recent",),
                    citations={"obs1_recent": CIT_C},
                ),
            ),
        ),
    )


def test_full_keeps_prefix_verbatim_and_in_order() -> None:
    projected = project_history(
        _groups(), mode=HistoryMode.FULL, keep_recent_groups=1, max_history_bytes=10_000
    )
    assert [r.call_id for r in projected.kept_results] == [
        "call-1",
        "call-2",
        "call-3",
        "call-4",
    ]
    assert projected.summary_text == ""
    assert projected.summary_evidence_keys == ()
    assert projected.question_with_summary("next?") == "next?"
    assert [item.reason for item in projected.items] == ["FULL_PREFIX"] * 4
    assert projected.kept_group_indexes == (0, 1, 2)


def test_trim_drops_older_groups_whole_without_summary() -> None:
    projected = project_history(
        _groups(), mode=HistoryMode.TRIM, keep_recent_groups=1, max_history_bytes=10_000
    )
    assert [r.call_id for r in projected.kept_results] == ["call-4"]
    assert projected.summary_text == ""
    omitted = [i for i in projected.items if i.disposition.value == "OMITTED"]
    assert [i.call_id for i in omitted] == ["call-1", "call-2", "call-3"]
    # Omitted references stay visible in the matrix but grant nothing here.
    assert omitted[0].evidence_keys == ("obs1_early",)
    assert omitted[0].citations == (CIT_A,)
    assert not omitted[0].ref_only


def test_compact_summarizes_older_groups_ref_only() -> None:
    projected = project_history(
        _groups(),
        mode=HistoryMode.COMPACT,
        keep_recent_groups=1,
        max_history_bytes=10_000,
    )
    assert [r.call_id for r in projected.kept_results] == ["call-4"]
    assert projected.summary_evidence_keys == ("obs1_early", "unit_old")
    assert "obs1_early" in projected.summary_text
    assert CIT_A in projected.summary_text
    assert "COMPACTED_HISTORY_DATA" in projected.summary_text
    question = projected.question_with_summary("what now?")
    assert question.startswith("COMPACTED_HISTORY_DATA")
    assert question.endswith("what now?")
    # Summarized citations are not among kept results, so they cannot grant.
    kept_citations = {
        c for r in projected.kept_results for c in r.citations.values()
    }
    assert kept_citations == {CIT_C}
    assert all(item.ref_only for item in projected.summarized_items)
    assert [i.call_id for i in projected.summarized_items] == [
        "call-1",
        "call-2",
        "call-3",
    ]


def test_three_modes_are_distinct_views_of_one_prefix() -> None:
    groups = _groups()
    full = project_history(
        groups, mode=HistoryMode.FULL, keep_recent_groups=1, max_history_bytes=10_000
    )
    trim = project_history(
        groups, mode=HistoryMode.TRIM, keep_recent_groups=1, max_history_bytes=10_000
    )
    compact = project_history(
        groups,
        mode=HistoryMode.COMPACT,
        keep_recent_groups=1,
        max_history_bytes=10_000,
    )
    assert full.total_history_bytes > trim.total_history_bytes
    assert compact.total_history_bytes > trim.total_history_bytes
    assert compact.kept_results == trim.kept_results
    assert compact.summary_text != trim.summary_text


def test_projection_over_cap_stops_instead_of_silently_trimming() -> None:
    with pytest.raises(ProjectionRejected) as caught:
        project_history(
            _groups(), mode=HistoryMode.FULL, keep_recent_groups=1, max_history_bytes=10
        )
    assert caught.value.code == "HISTORY_EXCEEDS_CAP"


def test_projection_rejects_duplicate_calls_and_bad_pins() -> None:
    dup = (_groups()[0], HistoryGroup("again", (_result("call-1"),)))
    with pytest.raises(ProjectionRejected) as caught:
        project_history(
            dup, mode=HistoryMode.FULL, keep_recent_groups=1, max_history_bytes=10_000
        )
    assert caught.value.code == "PREFIX_CALL_DUPLICATE"
    with pytest.raises(ProjectionRejected) as caught:
        project_history(
            _groups(),
            mode=HistoryMode.TRIM,
            keep_recent_groups=9,
            max_history_bytes=10_000,
        )
    assert caught.value.code == "KEEP_RECENT_INVALID"
    with pytest.raises(ProjectionRejected):
        HistoryGroup("not a label!", (_result("call-x"),))


def test_measure_model_request_separates_channels_and_schemas() -> None:
    request = ModelRequest(
        round_index=2,
        messages=(
            Message(Channel.POLICY, "policy"),
            Message(Channel.USER, "question"),
            Message(Channel.TOOL, "tool-data", call_id="call-1"),
        ),
        tool_schemas={"tool": {"type": "function"}},
        budget=RunBudget(),
        paired_results=(_result("call-1"),),
    )
    measured = measure_model_request(request)
    assert measured.policy_bytes == len("policy")
    assert measured.user_bytes == len("question")
    assert measured.tool_bytes == len("tool-data")
    assert measured.schema_bytes > 0
    assert measured.paired_count == 1
    assert measured.total_bytes == (
        measured.policy_bytes
        + measured.user_bytes
        + measured.tool_bytes
        + measured.schema_bytes
    )


def test_scoring_passes_clean_run_and_traces_summary_refs() -> None:
    score = score_mode_evidence(
        ModeEvidence(
            mode="COMPACT",
            stop="COMPLETED",
            citation_passed=True,
            granted_citations=(CIT_C,),
            cited_citations=(CIT_C,),
            delivered_evidence_keys=("obs1_recent", "obs1_early"),
            summary_evidence_keys=("obs1_early", "unit_old"),
            observed_claims=1,
            hypothesis_claims=1,
            gap_claims=1,
            next_read_claims=1,
        )
    )
    assert score.verdict == "PASS"
    assert score.citation == "PASS"
    assert score.ref_trace == "PASS"
    assert score.broken_refs == ()
    assert score.summary_refs_total == 2
    assert score.summary_refs_traced == 1


def test_scoring_fails_closed_on_broken_ref_and_gaps_missing_sections() -> None:
    score = score_mode_evidence(
        ModeEvidence(
            mode="TRIM",
            stop="CITATION_REJECTED",
            citation_passed=False,
            granted_citations=(CIT_C,),
            cited_citations=(CIT_C, CIT_ALIEN),
            delivered_evidence_keys=("obs1_recent",),
            observed_claims=2,
        )
    )
    assert score.verdict == "FAIL"
    assert score.citation == "FAIL"
    assert score.ref_trace == "FAIL"
    assert score.broken_refs == (CIT_ALIEN,)
    assert score.uncertainty == "GAP"
    assert score.gap_reporting == "GAP"
    assert score.next_step == "GAP"
    assert score.fact_claims == 2
