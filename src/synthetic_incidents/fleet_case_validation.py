"""Validate frozen fleet evaluation cases against the generated batch.

Re-derives every fact the freeze asserts: quota arithmetic, split-unit
ownership, key resolution against generated records and source bytes,
distractor exclusion reasons, exactly-one missing condition, leak checks,
and freeze identity. Raises FleetCaseError on the first violation.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime
from hashlib import sha256

from .fleet_cases import (
    DEV_RETRIEVAL_ANSWERABLE_DENOMINATOR,
    DOCUMENT_DISTRACTOR_REASONS,
    FREEZE_K,
    FREEZE_TOKEN_METHOD,
    FREEZE_VALIDITY_POLICY,
    FleetCaseError,
    MISSING_CONDITIONS,
    OBSERVATION_DISTRACTOR_REASONS,
    SIDE_GROUP_QUOTA,
    SIDE_TRACK_GROUP_QUOTA,
    SIDE_TRACK_QUOTA,
    TRACK_GROUP_QUOTA,
    GROUPS,
    TRACKS,
    TRAP_QUOTAS,
    case_set_sha256,
    derive_corpus_freeze,
    family_split,
    incident_split,
)
from .fleet_corpus_publish import STANDARD_CHUNK_CONFIG
from .fleet_scenario import (
    fleet_affected_service_id,
    fleet_incident_group,
    fleet_incident_timing,
    fleet_missing_condition,
)
from .fleet_telemetry import fleet_correction_deliveries
from .models import SourceRecord, SyntheticDataset
from .serialization import canonical_json, format_utc


def _parse_ts(value: object) -> datetime:
    return datetime.fromisoformat(str(value).replace('Z', '+00:00'))

_HEADING_RE = re.compile(rb"(?m)^(#{1,6})[ \t]+([^\r\n]+?)[ \t]*\r?$")


def section_spans(body: bytes) -> tuple[tuple[int, int], ...]:
    """Return half-open byte spans of every heading-led section."""
    headings = [match.start() for match in _HEADING_RE.finditer(body)]
    if not headings:
        return ()
    return tuple(
        (start, headings[index + 1] if index + 1 < len(headings) else len(body))
        for index, start in enumerate(headings)
    )


def section_path_at(body: bytes, byte_start: int) -> list[str]:
    """Return the heading path (root to leaf) owning ``byte_start``."""
    stack: list[tuple[int, str]] = []
    path: list[str] = []
    for match in _HEADING_RE.finditer(body):
        if match.start() > byte_start:
            break
        level = len(match.group(1))
        title = match.group(2).decode("utf-8")
        while stack and stack[-1][0] >= level:
            stack.pop()
        stack.append((level, title))
        path = [text for _level, text in stack]
    return path


def sentence_spans(body: bytes) -> list[tuple[int, int, str]]:
    """Return (start, end, text) for each sentence inside every section."""
    spans: list[tuple[int, int, str]] = []
    for section_start, section_end in section_spans(body):
        heading_end = body.find(b"\n", section_start, section_end)
        cursor = section_end if heading_end < 0 else heading_end + 1
        while cursor < section_end:
            while cursor < section_end and body[cursor : cursor + 1].isspace():
                cursor += 1
            if cursor >= section_end:
                break
            period = body.find(b".", cursor, section_end)
            if period < 0:
                break
            spans.append(
                (cursor, period + 1, body[cursor : period + 1].decode("utf-8"))
            )
            cursor = period + 1
    return spans


def span_inside_one_chunk(body: bytes, start: int, end: int) -> bool:
    """Return whether [start, end) fits one standard 600-byte section chunk."""
    for section_start, section_end in section_spans(body):
        if section_start <= start and end <= section_end:
            return (start - section_start) // 600 == (end - 1 - section_start) // 600
    return False


# --- Validation ---------------------------------------------------------------

_REQUIRED_CASE_FIELDS = {
    "case_id",
    "track",
    "incident_group",
    "answerability",
    "primary_trap",
    "secondary_traps",
    "scope",
    "cutoff_utc",
    "window",
    "incident_id",
    "required_observation_keys",
    "required_document_spans",
    "distractor_observation_keys",
    "distractor_document_spans",
    "gap",
    "split",
    "split_unit_id",
    "query",
    "counter_query",
    "expected_retrieval_empty",
}


def _fail(case_id: object, message: str) -> None:
    raise FleetCaseError(f"case {case_id}: {message}")


def _event_time(record: SourceRecord) -> datetime | None:
    for field in ("event_time_utc", "started_at_utc", "opened_at_utc"):
        if field in record.payload:
            return _parse_ts(record.payload[field])
    return None


def _document_current(record: SourceRecord, cutoff: datetime) -> bool:
    valid_from = _parse_ts(record.payload["valid_from_utc"])
    valid_to = record.payload["valid_to_utc"]
    effective = valid_from <= cutoff and (
        valid_to is None or cutoff < _parse_ts(valid_to)
    )
    return effective and record.source_available_at_utc <= cutoff


def _document_effective(record: SourceRecord, cutoff: datetime) -> bool:
    valid_from = _parse_ts(record.payload["valid_from_utc"])
    valid_to = record.payload["valid_to_utc"]
    return valid_from <= cutoff and (valid_to is None or cutoff < _parse_ts(valid_to))


class _Universe:
    """Record universe: primary batch plus the correction deliveries."""

    def __init__(self, dataset: SyntheticDataset) -> None:
        self.records = list(dataset.records) + list(fleet_correction_deliveries(dataset))
        self.by_key: dict[tuple[str, str, int], SourceRecord] = {}
        for record in self.records:
            key = (record.source_name, record.source_record_id, record.source_version)
            self.by_key.setdefault(key, record)
        self.documents: dict[tuple[str, int], SourceRecord] = {}
        for record in dataset.records:
            if record.source_name == "document_version":
                self.documents[
                    (str(record.payload["document_id"]), int(str(record.payload["document_version"])))
                ] = record
        self.span_ids = {
            str(r.payload["span_id"]) for r in self.records if r.source_name == "trace_span"
        }
        self.span_by_id = {
            str(r.payload["span_id"]): r
            for r in self.records
            if r.source_name == "trace_span"
        }
        self.incident_by_id = {
            str(r.payload["incident_id"]): r
            for r in dataset.records
            if r.source_name == "incident"
        }


def validate_fleet_cases(
    cases: Sequence[Mapping[str, object]],
    freeze: Mapping[str, object],
    dataset: SyntheticDataset,
) -> None:
    """Raise unless ``cases`` + ``freeze`` satisfy every frozen contract."""
    universe = _Universe(dataset)
    _validate_quotas(cases)
    for case in cases:
        _validate_case(case, universe, dataset)
    _validate_freeze(cases, freeze, dataset)


def _validate_quotas(cases: Sequence[Mapping[str, object]]) -> None:
    if len(cases) != 96:
        raise FleetCaseError(f"case set must hold 96 cases, found {len(cases)}")
    ids = [str(case["case_id"]) for case in cases]
    if len(set(ids)) != len(ids):
        raise FleetCaseError("case_id values must be unique")
    signatures = [
        canonical_json({k: v for k, v in case.items() if k != "case_id"}) for case in cases
    ]
    if len(set(signatures)) != len(signatures):
        raise FleetCaseError(
            "scoring-content duplicates found: cases must be pairwise "
            "distinct ignoring case_id"
        )
    track_group: Counter[tuple[str, str]] = Counter()
    side_track: Counter[tuple[str, str]] = Counter()
    side_group: Counter[tuple[str, str]] = Counter()
    side_track_group: Counter[tuple[str, str, str]] = Counter()
    trap_total: Counter[str] = Counter()
    trap_group: Counter[tuple[str, str]] = Counter()
    trap_side: Counter[tuple[str, str]] = Counter()
    for case in cases:
        track, group = str(case["track"]), str(case["incident_group"])
        trap, split = str(case["primary_trap"]), str(case["split"])
        track_group[(track, group)] += 1
        side_track[(split, track)] += 1
        side_group[(split, group)] += 1
        side_track_group[(split, track, group)] += 1
        trap_total[trap] += 1
        trap_group[(trap, group)] += 1
        trap_side[(trap, split)] += 1
    for track, groups in TRACK_GROUP_QUOTA.items():
        for group, expected in groups.items():
            actual = track_group[(track, group)]
            if actual != expected:
                raise FleetCaseError(
                    f"track/group quota {track}/{group}: expected {expected}, found {actual}"
                )
    for split in ("dev", "holdout"):
        for track, expected in SIDE_TRACK_QUOTA.items():
            if side_track[(split, track)] != expected:
                raise FleetCaseError(f"side quota {split}/{track} violated")
        for group, expected in SIDE_GROUP_QUOTA.items():
            if side_group[(split, group)] != expected:
                raise FleetCaseError(f"side quota {split}/{group} violated")
        for track, groups in SIDE_TRACK_GROUP_QUOTA.items():
            for group, expected in groups.items():
                if side_track_group[(split, track, group)] != expected:
                    raise FleetCaseError(
                        f"side track/group quota {split}/{track}/{group} violated"
                    )
    for trap, (total, suff, insuff, noisy, dev, _hold) in TRAP_QUOTAS.items():
        if trap_total[trap] != total:
            raise FleetCaseError(
                f"trap quota {trap}: expected {total} cases, found {trap_total[trap]}"
            )
        expected_groups = {
            "sufficient": suff,
            "insufficient": insuff,
            "noisy_resolvable": noisy,
        }
        for group, expected in expected_groups.items():
            if trap_group[(trap, group)] != expected:
                raise FleetCaseError(f"trap/group quota {trap}/{group} violated")
        if trap_side[(trap, "dev")] != dev:
            raise FleetCaseError(
                f"trap dev quota {trap}: expected {dev}, found {trap_side[(trap, 'dev')]}"
            )
    if sum(trap_total.values()) != 96:
        raise FleetCaseError("trap quotas do not reconcile to 96 cases")
    dev_answerable_retrieval = sum(
        1
        for case in cases
        if case["split"] == "dev"
        and case["track"] == "retrieval"
        and case["answerability"] == "ANSWERABLE"
    )
    if dev_answerable_retrieval != DEV_RETRIEVAL_ANSWERABLE_DENOMINATOR:
        raise FleetCaseError("dev retrieval ANSWERABLE denominator must be exactly 15")


def _validate_case(
    case: Mapping[str, object], universe: _Universe, dataset: SyntheticDataset
) -> None:
    case_id = case.get("case_id")
    if set(case) != _REQUIRED_CASE_FIELDS:
        _fail(case_id, f"schema fields differ: extra={sorted(set(case) - _REQUIRED_CASE_FIELDS)} missing={sorted(_REQUIRED_CASE_FIELDS - set(case))}")
    track = str(case["track"])
    group = str(case["incident_group"])
    split = str(case["split"])
    trap = str(case["primary_trap"])
    if track not in TRACKS or group not in GROUPS or split not in ("dev", "holdout"):
        _fail(case_id, "track/group/split outside vocabulary")
    if trap not in TRAP_QUOTAS:
        _fail(case_id, f"unknown primary trap {trap}")
    expected_answerability = (
        "INSUFFICIENT_EVIDENCE" if group == "insufficient" else "ANSWERABLE"
    )
    if case["answerability"] != expected_answerability:
        _fail(case_id, "answerability does not match incident_group")
    scope = case["scope"]
    assert isinstance(scope, Mapping)
    if scope.get("environment_id") != "synthetic-production":
        _fail(case_id, "scope environment must be synthetic-production")
    cutoff = _parse_ts(case["cutoff_utc"])
    window = case["window"]
    assert isinstance(window, Mapping)
    window_start, window_end = _parse_ts(window["start"]), _parse_ts(window["end"])
    if not window_start < window_end:
        _fail(case_id, "window must be a non-empty half-open interval")
    incident_id = case["incident_id"]
    if track in ("structured", "mixed"):
        if not isinstance(incident_id, str):
            _fail(case_id, "structured/mixed cases require incident_id")
        incident = universe.incident_by_id.get(incident_id)
        if incident is None:
            _fail(case_id, "incident_id does not resolve")
        index = _incident_index(dataset, incident_id)
        if fleet_incident_group(index) != group:
            _fail(case_id, "incident_group contradicts the incident label group")
        if incident_split(index) != split:
            _fail(case_id, "split contradicts the incident split unit")
        if case["split_unit_id"] != incident_id:
            _fail(case_id, "split_unit_id must be the incident_id")
        timing = fleet_incident_timing(index)
        published = {format_utc(timing.primary_cutoff_utc)}
        if timing.secondary_cutoff_utc is not None:
            published.add(format_utc(timing.secondary_cutoff_utc))
        if cursor := str(case["cutoff_utc"]):
            if cursor not in published:
                _fail(case_id, "cutoff is not a published Gold cutoff of the incident")
        if window_start != timing.window_start_utc or window_end != timing.window_end_utc:
            _fail(case_id, "window must equal the incident window")
        affected = fleet_affected_service_id(index)
        if affected not in [str(s) for s in scope["service_ids"]]:  # type: ignore[arg-type]
            _fail(case_id, "scope must include the affected service")
    else:
        if incident_id is not None:
            _fail(case_id, "pure retrieval cases carry no incident_id")
        unit = str(case["split_unit_id"])
        service_id, _, topic = unit.partition("|")
        if family_split(service_id, topic) != split:
            _fail(case_id, "split contradicts the document-family split unit")
    # Track evidence shape.
    required_obs = case["required_observation_keys"]
    required_spans = case["required_document_spans"]
    assert isinstance(required_obs, list) and isinstance(required_spans, list)
    if track == "structured" and required_spans:
        _fail(case_id, "structured cases carry observation keys only")
    if track == "retrieval" and required_obs:
        _fail(case_id, "retrieval cases carry document spans only")
    if track == "mixed" and case["expected_retrieval_empty"] and required_spans:
        _fail(case_id, "expected-empty mixed leg cannot carry required spans")
    if group == "insufficient":
        if case["gap"] is None:
            _fail(case_id, "insufficient cases require exactly one gap")
        gap = case["gap"]
        assert isinstance(gap, Mapping)
        if gap.get("missing_condition") not in MISSING_CONDITIONS:
            _fail(case_id, "gap missing_condition outside the enum")
        if not gap.get("assertion") or not gap.get("verification"):
            _fail(case_id, "gap must name the missing link and its verification")
        if track in ("structured", "mixed"):
            index = _incident_index(dataset, str(incident_id))
            if gap["missing_condition"] != fleet_missing_condition(index):
                _fail(case_id, "gap condition must equal the incident missing condition")
        if track == "retrieval" and required_spans:
            _fail(case_id, "insufficient retrieval cases are expected-empty")
    elif case["gap"] is not None:
        _fail(case_id, "only insufficient cases carry a gap")
    if case["expected_retrieval_empty"] != (
        group == "insufficient" and track in ("retrieval", "mixed")
    ):
        _fail(case_id, "expected_retrieval_empty flag inconsistent with track/group")
    # Sufficient cases are pure: no distractors of either kind.
    if group == "sufficient" and (case["distractor_observation_keys"] or case["distractor_document_spans"]):
        _fail(case_id, "sufficient cases carry no distractors")
    if group == "noisy_resolvable" and not (
        case["distractor_observation_keys"] or case["distractor_document_spans"]
    ):
        _fail(case_id, "noisy cases require at least one distractor")
    # Required evidence resolution (AND semantics: every key must resolve).
    for key in required_obs:
        _validate_required_obs(case_id, key, universe, cutoff, window_start, window_end)
    for span in required_spans:
        _validate_required_span(case_id, span, universe, cutoff)
    for entry in case["distractor_observation_keys"]:  # type: ignore[union-attr]
        _validate_distractor_obs(case_id, entry, universe, cutoff, scope, dataset, incident_id)
    for entry in case["distractor_document_spans"]:  # type: ignore[union-attr]
        _validate_distractor_span(case_id, entry, universe, cutoff, scope, required_spans)
    _validate_no_leak(case_id, case, universe)


def _incident_index(dataset: SyntheticDataset, incident_id: str) -> int:
    incidents = sorted(
        (r for r in dataset.records if r.source_name == "incident"),
        key=lambda r: str(r.payload["opened_at_utc"]),
    )
    for index, record in enumerate(incidents):
        if record.payload["incident_id"] == incident_id:
            return index
    raise FleetCaseError(f"incident {incident_id} not found")


def _validate_required_obs(case_id, key, universe, cutoff, window_start, window_end) -> None:
    assert isinstance(key, Mapping)
    record = universe.by_key.get(
        (str(key["source_name"]), str(key["source_record_id"]), int(str(key["source_version"])))
    )
    if record is None:
        _fail(case_id, f"required observation key does not resolve: {key}")
    if record.source_available_at_utc > cutoff:
        _fail(case_id, "required observation key is not available at cutoff")
    moment = _event_time(record)
    if moment is not None and record.source_name != "document_version":
        if not (window_start <= moment < window_end or moment <= cutoff):
            _fail(case_id, "required observation key event outside the case window")
        if moment > cutoff and record.source_name != "alert_event":
            _fail(case_id, "required observation key event after cutoff")


def _span_record(span, universe) -> SourceRecord:
    record = universe.documents.get(
        (str(span["document_id"]), int(str(span["document_version"])))
    )
    if record is None:
        raise FleetCaseError(f"document span does not resolve: {span}")
    return record


def _validate_required_span(case_id, span, universe, cutoff) -> None:
    assert isinstance(span, Mapping)
    try:
        record = _span_record(span, universe)
    except FleetCaseError:
        _fail(case_id, "required document span does not resolve")
        raise
    if not _document_current(record, cutoff):
        _fail(case_id, "required document revision is not current at cutoff")
    body = str(record.payload["body_text"]).encode("utf-8")
    start, end = int(str(span["byte_start"])), int(str(span["byte_end"]))
    if not (0 <= start < end <= len(body)):
        _fail(case_id, "required span byte range outside the body")
    try:
        body[start:end].decode("utf-8")
    except UnicodeDecodeError:
        _fail(case_id, "required span is not strict UTF-8")
    if list(span["section_path"]) != section_path_at(body, start):  # type: ignore[arg-type]
        _fail(case_id, "required span section_path does not match the body heading path")
    if not span_inside_one_chunk(body, start, end):
        _fail(case_id, "required span crosses a standard chunk boundary")
    if span.get("content_sha256") not in (None, sha256(body).hexdigest()):
        _fail(case_id, "required span content_sha256 mismatch")


def _validate_distractor_obs(case_id, entry, universe, cutoff, scope, dataset, incident_id) -> None:
    assert isinstance(entry, Mapping)
    reason = str(entry.get("reason"))
    if reason not in OBSERVATION_DISTRACTOR_REASONS:
        _fail(case_id, f"observation distractor reason {reason} outside vocabulary")
    record = universe.by_key.get(
        (str(entry["source_name"]), str(entry["source_record_id"]), int(str(entry["source_version"])))
    )
    if record is None:
        _fail(case_id, "distractor observation key does not resolve")
    payload = record.payload
    services = [str(s) for s in scope["service_ids"]]  # type: ignore[arg-type]
    if reason == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF":
        if not record.source_available_at_utc > cutoff:
            _fail(case_id, "NOT_AVAILABLE distractor must be unavailable at cutoff")
    elif reason == "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF":
        if record.source_name != "document_version" or _document_effective(record, cutoff):
            _fail(case_id, "NOT_EFFECTIVE distractor must be ineffective at cutoff")
    elif reason == "SERVICE_OUT_OF_SCOPE":
        if str(payload.get("service_id")) in services:
            _fail(case_id, "SERVICE_OUT_OF_SCOPE distractor service is in scope")
    elif reason == "UNRELATED_DEPLOYMENT":
        if str(payload.get("service_id")) in services:
            _fail(case_id, "UNRELATED_DEPLOYMENT distractor service is in scope")
    elif reason == "NO_CORRELATION_ID":
        if payload.get("correlation_id") is not None:
            _fail(case_id, "NO_CORRELATION_ID distractor carries a correlation id")
    elif reason == "MISSING_FOREIGN_REFERENCE":
        parent = payload.get("parent_span_id")
        if parent is None or str(parent) in universe.span_ids:
            _fail(case_id, "MISSING_FOREIGN_REFERENCE distractor parent exists")
    elif reason == "TRACE_PARENT_NOT_VISIBLE":
        if record.source_available_at_utc <= cutoff:
            _fail(case_id, "TRACE_PARENT distractor is visible at cutoff")
    elif reason == "ALIAS_NOT_EFFECTIVE_AT_CUTOFF":
        alias = scope.get("alias")
        if not isinstance(alias, Mapping) or str(payload.get("service_id")) == str(alias.get("resolved_service_id")):
            _fail(case_id, "ALIAS distractor must be the non-resolved alias meaning")


def _validate_distractor_span(case_id, entry, universe, cutoff, scope, required_spans) -> None:
    assert isinstance(entry, Mapping)
    reason = str(entry.get("reason"))
    if reason not in DOCUMENT_DISTRACTOR_REASONS:
        _fail(case_id, f"document distractor reason {reason} outside vocabulary")
    try:
        record = _span_record(entry, universe)
    except FleetCaseError:
        _fail(case_id, "distractor document span does not resolve")
        raise
    body = str(record.payload["body_text"]).encode("utf-8")
    start, end = int(str(entry["byte_start"])), int(str(entry["byte_end"]))
    if not (0 <= start < end <= len(body)):
        _fail(case_id, "distractor span byte range outside the body")
    if reason == "ROLE_CONTEXT_ONLY":
        if record.payload["document_kind"] != "POSTMORTEM":
            _fail(case_id, "ROLE_CONTEXT_ONLY distractor must be a postmortem")
    elif reason == "SERVICE_OUT_OF_SCOPE":
        if str(record.payload["service_id"]) in [str(s) for s in scope["service_ids"]]:  # type: ignore[arg-type]
            _fail(case_id, "SERVICE_OUT_OF_SCOPE document distractor is in scope")
    elif reason == "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF":
        if _document_effective(record, cutoff):
            _fail(case_id, "NOT_EFFECTIVE document distractor is effective at cutoff")
    elif reason == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF":
        if not record.source_available_at_utc > cutoff:
            _fail(case_id, "NOT_AVAILABLE document distractor is available at cutoff")
    elif reason == "CONTEXT_BUDGET_EXCEEDED":
        if len(body) <= 8192:
            _fail(case_id, "CONTEXT_BUDGET distractor body fits the budget")
    elif reason == "DISTRACTOR_BEFORE_DECISIVE_SPAN":
        same_doc = [
            int(str(span["byte_start"]))
            for span in required_spans  # type: ignore[union-attr]
            if str(span["document_id"]) == str(entry["document_id"])
            and int(str(span["document_version"])) == int(str(entry["document_version"]))
        ]
        if not same_doc or not start < min(same_doc):
            _fail(case_id, "BEFORE_DECISIVE distractor must precede the required span in its document")


def _validate_no_leak(case_id, case, universe) -> None:
    text = f"{case.get('query') or ''} {canonical_json(case.get('counter_query') or {})}"
    for span in case["required_document_spans"]:  # type: ignore[union-attr]
        record = universe.documents.get(
            (str(span["document_id"]), int(str(span["document_version"])))
        )
        assert record is not None
        body = str(record.payload["body_text"]).encode("utf-8")
        snippet = body[int(str(span["byte_start"])) : int(str(span["byte_end"]))].decode("utf-8")
        if len(snippet) > 40 and snippet[:40] in text:
            _fail(case_id, "query leaks required span text")
    lowered = str(case_id).lower()
    if "answer" in lowered or "correct" in lowered:
        _fail(case_id, "case_id embeds answer vocabulary")


def _validate_freeze(cases, freeze, dataset) -> None:
    derived = derive_corpus_freeze(dataset)
    checks = {
        "batch_id": derived["batch_id"],
        "manifest_version": "retrieval-corpus-v2",
        "snapshot_sha256": derived["snapshot_sha256"],
        "case_set_sha256": case_set_sha256(cases),
        "k": FREEZE_K,
        "validity_policy": FREEZE_VALIDITY_POLICY,
        "token_method": FREEZE_TOKEN_METHOD,
        "calibration_executed": False,
    }
    for field, expected in checks.items():
        if freeze.get(field) != expected:
            raise FleetCaseError(f"freeze field {field} does not match derivation")
    counts = freeze.get("corpus_counts")
    if not isinstance(counts, Mapping) or counts.get("files") != 108 or counts.get("chunks") != 888:
        raise FleetCaseError("freeze corpus counts must be 108 files / 888 chunks")
    chunk_config = freeze.get("chunk_config")
    if not isinstance(chunk_config, Mapping):
        raise FleetCaseError("freeze chunk_config missing")
    for field, expected in STANDARD_CHUNK_CONFIG.values.items():
        if chunk_config.get(field) != expected:
            raise FleetCaseError(f"freeze chunk_config field {field} not pinned")
    if chunk_config.get("unit_config_sha256") != derived["chunk_config"]["unit_config_sha256"]:  # type: ignore[index]
        raise FleetCaseError("freeze unit_config_sha256 mismatch")
    for split, field in (("dev", "dev_case_ids"), ("holdout", "holdout_case_ids")):
        expected_ids = sorted(str(c["case_id"]) for c in cases if c["split"] == split)
        if list(freeze.get(field) or []) != expected_ids:
            raise FleetCaseError(f"freeze {field} does not match the case split")
    unsigned = {k: v for k, v in freeze.items() if k != "freeze_id"}
    if freeze.get("freeze_id") != sha256(canonical_json(unsigned).encode("utf-8")).hexdigest():
        raise FleetCaseError("freeze_id does not match the freeze manifest hash")
