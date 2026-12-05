"""Score local retrieval exports against private, author-declared evidence.

The scorer is deliberately outside the Databricks notebook path. It consumes
body-free exports and a private expected-evidence document authored before
scoring. It never reads corpus bytes, never reads a rank to create a label,
never writes to a workspace, and never prints an expected document id or span.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from .retrieval_baseline import parse_utc_timestamp
from .retrieval_expected import ExpectedCase, ExpectedSet
from .retrieval_export import export_scoring_result
from .retrieval_scoring_contract import (
    MATCHING_RULE_VERSION,
    METRICS_VERSION,
    SCORING_SCHEMA_VERSION,
    invalid as _invalid,
)


@dataclass(frozen=True)
class CaseScore:
    """One case's local scoring detail.

    Local detail such as ``matched_expected_indexes`` is for the author. Only
    :meth:`ScoreReport.summary` and :meth:`ScoreReport.render` are safe to save
    as a shareable summary.
    """

    case_id: str
    status: str
    answerability: str
    scorable: bool
    unscored_reason: str | None
    expected_units: int
    returned_hits: int
    matched_units: int
    duplicate_overlap_hits: int
    partial_overlap_count: int
    wrong_revision_count: int
    out_of_scope_count: int
    stale_count: int
    revision_conflict_count: int
    hit_at_k: int | None
    recall_at_k: float | None
    first_valid_rank: int | None
    mrr: float | None
    empty_correct: int | None
    false_positive_count: int | None
    reason_codes: tuple[str, ...]
    matched_expected_indexes: tuple[int, ...]


@dataclass(frozen=True)
class ScoreReport:
    """Scores for one comparison configuration.

    Expected-empty cases are scored separately. ``PARTIAL`` and ``ERROR`` runs,
    and runs that return an ineligible hit, are reported but excluded from the
    quality denominators instead of being counted as misses.
    """

    expected_set_version: str
    cases: tuple[CaseScore, ...]

    def summary(self) -> dict[str, object]:
        """Return a leak-safe summary that contains no labels or evidence ids."""
        scored_evidence = [
            case
            for case in self.cases
            if case.scorable and case.answerability == "EVIDENCE"
        ]
        scored_no_answer = [
            case
            for case in self.cases
            if case.scorable and case.answerability == "NO_ANSWER"
        ]
        expected_units = sum(case.expected_units for case in scored_evidence)
        evidence_cases = len(scored_evidence)
        no_answer_cases = len(scored_no_answer)
        partial_cases = sum(case.status == "PARTIAL" for case in self.cases)
        error_cases = sum(case.status == "ERROR" for case in self.cases)
        scope_violation_cases = sum(
            case.unscored_reason == "SCOPE_LEAK" for case in self.cases
        )
        return {
            "scoring_schema_version": SCORING_SCHEMA_VERSION,
            "metrics_version": METRICS_VERSION,
            "matching_rule_version": MATCHING_RULE_VERSION,
            "expected_set_version": self.expected_set_version,
            "case_count": len(self.cases),
            "denominators": {
                "evidence_cases": evidence_cases,
                "expected_units": expected_units,
                "no_answer_cases": no_answer_cases,
                "partial_cases": partial_cases,
                "error_cases": error_cases,
                "scope_violation_cases": scope_violation_cases,
            },
            "metrics": {
                "hit_at_k": _mean_optional(
                    [case.hit_at_k for case in scored_evidence]
                ),
                "recall_at_k": (
                    sum(case.matched_units for case in scored_evidence) / expected_units
                    if expected_units
                    else None
                ),
                "mrr": _mean_optional([case.mrr for case in scored_evidence]),
                "empty_correct_rate": _mean_optional(
                    [case.empty_correct for case in scored_no_answer]
                ),
            },
            "diagnostics": {
                "returned_hits": sum(case.returned_hits for case in self.cases),
                "matched_units": sum(case.matched_units for case in self.cases),
                "duplicate_overlap_hits": sum(
                    case.duplicate_overlap_hits for case in self.cases
                ),
                "partial_overlap_count": sum(
                    case.partial_overlap_count for case in self.cases
                ),
                "wrong_revision_count": sum(
                    case.wrong_revision_count for case in self.cases
                ),
                "out_of_scope_count": sum(
                    case.out_of_scope_count for case in self.cases
                ),
                "stale_count": sum(case.stale_count for case in self.cases),
                "revision_conflict_count": sum(
                    case.revision_conflict_count for case in self.cases
                ),
                "false_positive_count": sum(
                    case.false_positive_count or 0 for case in self.cases
                ),
            },
        }

    def render(self) -> str:
        """Render counts and ratios without labels, expected ids or spans."""
        summary = self.summary()
        metrics = summary["metrics"]
        denominators = summary["denominators"]
        diagnostics = summary["diagnostics"]
        return "\n".join(
            [
                f"Scored {summary['case_count']} retrieval cases against private expected evidence.",
                (
                    f"evidence_cases={denominators['evidence_cases']} "
                    f"expected_units={denominators['expected_units']} "
                    f"hit@k={_format_ratio(metrics['hit_at_k'])} "
                    f"recall@k={_format_ratio(metrics['recall_at_k'])} "
                    f"mrr={_format_ratio(metrics['mrr'])}"
                ),
                (
                    f"no_answer_cases={denominators['no_answer_cases']} "
                    f"empty_correct_rate={_format_ratio(metrics['empty_correct_rate'])} "
                    f"false_positive_count={diagnostics['false_positive_count']}"
                ),
                (
                    f"partial_cases={denominators['partial_cases']} "
                    f"error_cases={denominators['error_cases']} "
                    f"scope_violation_cases={denominators['scope_violation_cases']}"
                ),
                (
                    f"duplicate_overlap_hits={diagnostics['duplicate_overlap_hits']} "
                    f"partial_overlap_count={diagnostics['partial_overlap_count']} "
                    f"wrong_revision_count={diagnostics['wrong_revision_count']} "
                    f"out_of_scope_count={diagnostics['out_of_scope_count']} "
                    f"stale_count={diagnostics['stale_count']} "
                    f"revision_conflict_count={diagnostics['revision_conflict_count']}"
                ),
                "No labels or expected evidence IDs were printed.",
            ]
        )


def _mean_optional(values: Sequence[int | float | None]) -> float | None:
    present = [float(value) for value in values if value is not None]
    return sum(present) / len(present) if present else None


def _format_ratio(value: object) -> str:
    return "n/a" if value is None else f"{float(value):.4f}"


def score_export(expected_set: ExpectedSet, envelope: Mapping[str, object]) -> CaseScore:
    """Score one exported run against the private case with the same query."""
    exported = export_scoring_result(envelope)
    case = _case_for_export(expected_set, exported)
    return _score_case(case, exported)


def score_retrieval(
    expected_set: ExpectedSet, envelopes: Iterable[Mapping[str, object]]
) -> ScoreReport:
    """Score one query/config batch; each expected case needs exactly one result.

    Call this once per comparison configuration. Mixing engine, unit or ranking
    configurations in one call is rejected so a report never averages unrelated
    runs.
    """
    scores: list[CaseScore] = []
    seen_cases: set[str] = set()
    configurations: set[tuple[object, ...]] = set()
    for envelope in envelopes:
        exported = export_scoring_result(envelope)
        configurations.add(_configuration_identity(exported))
        if len(configurations) > 1:
            raise _invalid(
                "MIXED_CONFIGURATION",
                "SCORE",
                "One score-retrieval call must contain one query/config configuration",
            )
        case = _case_for_export(expected_set, exported)
        if case.case_id in seen_cases:
            raise _invalid(
                "DUPLICATE_RESULT",
                "SCORE",
                f"Case {case.case_id} received more than one result",
            )
        seen_cases.add(case.case_id)
        scores.append(_score_case(case, exported))
    missing = [case.case_id for case in expected_set.cases if case.case_id not in seen_cases]
    if missing:
        raise _invalid(
            "RESULT_MISSING",
            "SCORE",
            "A result is missing for an expected case",
        )
    return ScoreReport(expected_set.expected_set_version, tuple(scores))


def _configuration_identity(exported: Mapping[str, object]) -> tuple[object, ...]:
    engine = exported["engine"]
    unit = exported["unit_config"]
    ranking = exported["ranking"]
    return (
        engine["kind"],
        engine["id"],
        engine["config_sha256"],
        unit["unit_kind"],
        unit["unit_config_sha256"],
        ranking["config_sha256"],
        exported["snapshot"]["snapshot_sha256"],
    )


def _case_for_export(
    expected_set: ExpectedSet, exported: Mapping[str, object]
) -> ExpectedCase:
    query = exported["query"]
    query_sha256 = str(query["text_sha256"])
    candidates = [case for case in expected_set.cases if case.query_sha256 == query_sha256]
    if not candidates:
        raise _invalid(
            "RESULT_UNMATCHED",
            "SCORE",
            "No expected case matches this result query hash",
        )
    if len(candidates) > 1:
        case_id = query.get("case_id")
        candidates = [case for case in candidates if case.case_id == case_id]
        if len(candidates) != 1:
            raise _invalid(
                "RESULT_AMBIGUOUS",
                "SCORE",
                "More than one expected case matches this result query hash",
            )
    return candidates[0]


def _score_case(case: ExpectedCase, exported: Mapping[str, object]) -> CaseScore:
    _require_case_scope(case, exported)
    status = str(exported["status"])
    hits = exported["hits"]
    assert isinstance(hits, list)
    reason_codes = tuple(str(code) for code in exported["reason_codes"])
    returned_hits = len(hits)
    if status in {"PARTIAL", "ERROR"}:
        return _unscored_case(case, status, returned_hits, reason_codes)
    if case.answerability == "NO_ANSWER":
        out_of_scope, stale, conflicts = _scope_counts(hits, case)
        unscored_reason = (
            "REVISION_CONFLICT"
            if conflicts
            else "SCOPE_LEAK"
            if out_of_scope or stale
            else None
        )
        false_positive = returned_hits if status == "HIT" and unscored_reason is None else 0
        empty_correct = 1 if status == "EMPTY" and unscored_reason is None else 0
        return CaseScore(
            case_id=case.case_id,
            status=status,
            answerability=case.answerability,
            scorable=unscored_reason is None,
            unscored_reason=unscored_reason,
            expected_units=0,
            returned_hits=returned_hits,
            matched_units=0,
            duplicate_overlap_hits=0,
            partial_overlap_count=0,
            wrong_revision_count=0,
            out_of_scope_count=out_of_scope,
            stale_count=stale,
            revision_conflict_count=conflicts,
            hit_at_k=None,
            recall_at_k=None,
            first_valid_rank=None,
            mrr=None,
            empty_correct=empty_correct if unscored_reason is None else None,
            false_positive_count=false_positive if unscored_reason is None else None,
            reason_codes=reason_codes,
            matched_expected_indexes=(),
        )

    expected_units = case.expected_units
    if status == "EMPTY":
        return CaseScore(
            case_id=case.case_id,
            status=status,
            answerability=case.answerability,
            scorable=True,
            unscored_reason=None,
            expected_units=expected_units,
            returned_hits=0,
            matched_units=0,
            duplicate_overlap_hits=0,
            partial_overlap_count=0,
            wrong_revision_count=0,
            out_of_scope_count=0,
            stale_count=0,
            revision_conflict_count=0,
            hit_at_k=0,
            recall_at_k=0.0 if expected_units else None,
            first_valid_rank=None,
            mrr=0.0 if expected_units else None,
            empty_correct=None,
            false_positive_count=None,
            reason_codes=reason_codes,
            matched_expected_indexes=(),
        )

    matched_ranks: list[list[int]] = [[] for _ in case.expected_evidence]
    out_of_scope, stale, conflicts = _scope_counts(hits, case)
    partial_overlap = 0
    wrong_revision = 0
    expected_document_ids = {
        evidence.document_id for evidence in case.expected_evidence
    }
    for hit in hits:
        if _scope_violation(hit, case) is not None:
            continue
        exact_revision = False
        hit_rank = int(hit["rank"])
        for index, evidence in enumerate(case.expected_evidence):
            document = hit["document"]
            if document["document_id"] != evidence.document_id:
                continue
            if (
                document["manifest_version"] != evidence.manifest_version
                or document["document_version"] != evidence.document_version
                or document["content_sha256"] != evidence.content_sha256
            ):
                continue
            exact_revision = True
            if evidence.grain == "DOCUMENT":
                matched_ranks[index].append(hit_rank)
                continue
            unit = hit["unit"]
            hit_start = int(unit["byte_start"])
            hit_end = int(unit["byte_end"])
            assert evidence.byte_start is not None and evidence.byte_end is not None
            if evidence.byte_start >= hit_start and evidence.byte_end <= hit_end:
                matched_ranks[index].append(hit_rank)
            elif evidence.byte_start < hit_end and hit_start < evidence.byte_end:
                partial_overlap += 1
        document = hit["document"]
        if (
            not exact_revision
            and document["document_id"] in expected_document_ids
            and document["manifest_version"] == case.manifest_version
        ):
            wrong_revision += 1

    matched_units = sum(1 for ranks in matched_ranks if ranks)
    duplicate_overlap = sum(max(0, len(ranks) - 1) for ranks in matched_ranks)
    first_rank = min(
        (min(ranks) for ranks in matched_ranks if ranks), default=None
    )
    unscored_reason = (
        "REVISION_CONFLICT"
        if conflicts
        else "SCOPE_LEAK"
        if out_of_scope or stale
        else None
    )
    scorable = unscored_reason is None
    return CaseScore(
        case_id=case.case_id,
        status=status,
        answerability=case.answerability,
        scorable=scorable,
        unscored_reason=unscored_reason,
        expected_units=expected_units,
        returned_hits=returned_hits,
        matched_units=matched_units,
        duplicate_overlap_hits=duplicate_overlap,
        partial_overlap_count=partial_overlap,
        wrong_revision_count=wrong_revision,
        out_of_scope_count=out_of_scope,
        stale_count=stale,
        revision_conflict_count=conflicts,
        hit_at_k=1 if matched_units else 0,
        recall_at_k=matched_units / expected_units if expected_units else None,
        first_valid_rank=first_rank,
        mrr=1.0 / first_rank if first_rank is not None else 0.0,
        empty_correct=None,
        false_positive_count=None,
        reason_codes=reason_codes,
        matched_expected_indexes=tuple(
            index for index, ranks in enumerate(matched_ranks) if ranks
        ),
    )


def _unscored_case(
    case: ExpectedCase, status: str, returned_hits: int, reason_codes: tuple[str, ...]
) -> CaseScore:
    return CaseScore(
        case_id=case.case_id,
        status=status,
        answerability=case.answerability,
        scorable=False,
        unscored_reason=status,
        expected_units=case.expected_units if case.answerability == "EVIDENCE" else 0,
        returned_hits=returned_hits,
        matched_units=0,
        duplicate_overlap_hits=0,
        partial_overlap_count=0,
        wrong_revision_count=0,
        out_of_scope_count=0,
        stale_count=0,
        revision_conflict_count=0,
        hit_at_k=None,
        recall_at_k=None,
        first_valid_rank=None,
        mrr=None,
        empty_correct=None,
        false_positive_count=None,
        reason_codes=reason_codes,
        matched_expected_indexes=(),
    )


def _require_case_scope(case: ExpectedCase, exported: Mapping[str, object]) -> None:
    snapshot = exported["snapshot"]
    query = exported["query"]
    comparisons = (
        ("snapshot.batch_id", snapshot["batch_id"], case.batch_id),
        ("snapshot.manifest_version", snapshot["manifest_version"], case.manifest_version),
        ("snapshot.snapshot_sha256", snapshot["snapshot_sha256"], case.snapshot_sha256),
        ("query.text_sha256", query["text_sha256"], case.query_sha256),
        ("as_of_utc", exported["as_of_utc"], case.as_of_utc),
        ("validity_policy", exported["validity_policy"], case.validity_policy),
        ("filters", exported["filters"], dict(case.filters)),
        ("k", exported["k"], case.k),
    )
    for name, observed, expected in comparisons:
        if observed != expected:
            raise _invalid(
                "SCORE_SCOPE_MISMATCH",
                "SCORE",
                f"A result and its expected case differ on {name}",
            )
    case_id = query.get("case_id")
    if case_id is not None and case_id != case.case_id:
        raise _invalid(
            "SCORE_SCOPE_MISMATCH",
            "SCORE",
            "A result query case_id differs from the expected case",
        )


def _scope_counts(
    hits: Sequence[Mapping[str, object]], case: ExpectedCase
) -> tuple[int, int, int]:
    out_of_scope = 0
    stale = 0
    conflicts = 0
    for hit in hits:
        reason = _scope_violation(hit, case)
        if reason == "STALE":
            stale += 1
        elif reason == "CONFLICT":
            conflicts += 1
        elif reason is not None:
            out_of_scope += 1
    return out_of_scope, stale, conflicts


def _scope_violation(hit: Mapping[str, object], case: ExpectedCase) -> str | None:
    document = hit["document"]
    if hit["revision_state"] == "REVISION_CONFLICT":
        return "CONFLICT"
    if document["manifest_version"] != case.manifest_version:
        return "SNAPSHOT"
    if parse_utc_timestamp(document["source_available_at_utc"], "availability") > parse_utc_timestamp(
        case.as_of_utc, "as_of_utc"
    ):
        return "AS_OF"
    valid_from = parse_utc_timestamp(document["valid_from_utc"], "valid_from_utc")
    as_of = parse_utc_timestamp(case.as_of_utc, "as_of_utc")
    if valid_from > as_of:
        return "AS_OF"
    valid_to = document["valid_to_utc"]
    expired = valid_to is not None and as_of >= parse_utc_timestamp(
        valid_to, "valid_to_utc"
    )
    if expired and case.validity_policy == "CURRENT_AT_AS_OF":
        return "STALE"
    if hit["validity_state"] == "NOT_YET_VALID":
        return "AS_OF"
    if case.validity_policy == "CURRENT_AT_AS_OF" and hit["validity_state"] == "EXPIRED":
        return "STALE"
    if case.validity_policy == "CURRENT_AT_AS_OF" and hit["revision_state"] == "HISTORICAL":
        return "STALE"
    filters = case.filters
    if "service_id" in filters and document["service_id"] != filters["service_id"]:
        return "FILTER"
    if "document_kinds" in filters and document["document_kind"] not in filters["document_kinds"]:
        return "FILTER"
    if "topic" in filters and document["topic"] != filters["topic"]:
        return "FILTER"
    return None
