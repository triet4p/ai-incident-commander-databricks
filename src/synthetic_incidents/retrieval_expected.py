"""Author and validate private expected evidence for local retrieval scoring.

Expected evidence is written before scoring at document or span grain. Evaluator
references are ``source_record_id`` values at event grain, not document spans;
a mapping therefore records its own basis and the evaluator references that
justify its case scope. This module never derives a label from a retrieval rank,
score or returned hit.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from .retrieval_baseline import (
    BaselineError,
    QueryScope,
    parse_utc_timestamp,
)
from .retrieval_scoring_contract import (
    SCORING_SCHEMA_VERSION,
    VALIDITY_POLICIES,
    case_id_field,
    digest_field,
    invalid as _invalid,
    text_field,
)
from .retrieval_snapshot import VerifiedSnapshot
from .serialization import format_utc

ANSWERABILITY_VALUES = frozenset({"EVIDENCE", "NO_ANSWER"})
GRAIN_VALUES = frozenset({"DOCUMENT", "SPAN"})
_DOCUMENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_EVIDENCE_FIELDS = frozenset(
    {
        "document_id",
        "document_version",
        "manifest_version",
        "content_sha256",
        "grain",
        "byte_start",
        "byte_end",
        "source_record_ids",
        "mapping_basis",
    }
)
_CASE_FIELDS = frozenset(
    {
        "case_id",
        "answerability",
        "query_sha256",
        "as_of_utc",
        "validity_policy",
        "filters",
        "k",
        "snapshot",
        "expected_evidence",
    }
)
_TOP_FIELDS = frozenset({"schema_version", "expected_set_version", "mapping_note", "cases"})
_SNAPSHOT_FIELDS = frozenset({"batch_id", "manifest_version", "snapshot_sha256"})


@dataclass(frozen=True)
class ExpectedEvidence:
    """One private expected unit at document or span grain.

    ``source_record_ids`` tie the author's expectation to evaluator
    references. ``mapping_basis`` explains the document/span choice in prose and
    is required so a label cannot be a bare ranking-derived guess.
    """

    document_id: str
    document_version: int
    manifest_version: str
    content_sha256: str
    grain: str
    byte_start: int | None
    byte_end: int | None
    source_record_ids: tuple[str, ...]
    mapping_basis: str

    @property
    def key(self) -> tuple[object, ...]:
        return (
            self.document_id,
            self.document_version,
            self.manifest_version,
            self.content_sha256,
            self.byte_start,
            self.byte_end,
        )


@dataclass(frozen=True)
class ExpectedCase:
    """One private case, pinned to one query scope and snapshot fingerprint."""

    case_id: str
    answerability: str
    query_sha256: str
    as_of_utc: str
    validity_policy: str
    filters: Mapping[str, object]
    k: int
    batch_id: str
    manifest_version: str
    snapshot_sha256: str
    expected_evidence: tuple[ExpectedEvidence, ...]

    @property
    def expected_units(self) -> int:
        return len(self.expected_evidence)


@dataclass(frozen=True)
class ExpectedSet:
    """A private expected-evidence document loaded from the ignored data tree."""

    expected_set_version: str
    cases: tuple[ExpectedCase, ...]
    mapping_note: str | None = None


def load_expected_set(path: Path) -> ExpectedSet:
    """Load a private expected set without echoing its labels on failure."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise _invalid(
            "EXPECTED_SET_UNAVAILABLE",
            "EXPECTED_SET",
            f"Could not read the private expected set: {error.strerror}",
        ) from error
    except json.JSONDecodeError as error:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"The private expected set is not valid JSON at line {error.lineno}",
        ) from error
    return parse_expected_set(payload)


def parse_expected_set(payload: object) -> ExpectedSet:
    """Validate the private mapping schema before any scoring happens."""
    if not isinstance(payload, Mapping):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", "The expected set must be an object")
    unknown = set(payload) - _TOP_FIELDS
    if unknown:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", "The expected set has unknown fields")
    if payload.get("schema_version") != SCORING_SCHEMA_VERSION:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"schema_version must be {SCORING_SCHEMA_VERSION}",
        )
    version = _text(payload.get("expected_set_version"), "expected_set_version")
    note = payload.get("mapping_note")
    if note is not None:
        note = _text(note, "mapping_note")
    raw_cases = payload.get("cases")
    if not isinstance(raw_cases, Sequence) or isinstance(raw_cases, (str, bytes)) or not raw_cases:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", "cases must be a non-empty list")
    cases: list[ExpectedCase] = []
    seen: set[str] = set()
    for index, raw_case in enumerate(raw_cases, start=1):
        case = _parse_case(raw_case, index)
        if case.case_id in seen:
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"Case {index} duplicates a case_id",
            )
        seen.add(case.case_id)
        cases.append(case)
    return ExpectedSet(version, tuple(cases), note)


def _parse_case(payload: object, index: int) -> ExpectedCase:
    if not isinstance(payload, Mapping):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} must be an object")
    unknown = set(payload) - _CASE_FIELDS
    if unknown:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} has unknown fields")
    missing = _CASE_FIELDS - set(payload)
    if missing:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} is incomplete")
    case_id = _case_id(payload["case_id"], f"Case {index} case_id")
    answerability = payload["answerability"]
    if answerability not in ANSWERABILITY_VALUES:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} answerability must be EVIDENCE or NO_ANSWER",
        )
    query_sha256 = _digest(payload["query_sha256"], f"Case {index} query_sha256")
    as_of_utc, validity_policy, filters, k = _normalize_scope(payload, index)
    raw_snapshot = payload["snapshot"]
    if not isinstance(raw_snapshot, Mapping) or set(raw_snapshot) != _SNAPSHOT_FIELDS:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} snapshot must contain batch_id, manifest_version and snapshot_sha256",
        )
    batch_id = _text(raw_snapshot["batch_id"], f"Case {index} snapshot batch_id")
    manifest_version = _text(
        raw_snapshot["manifest_version"], f"Case {index} snapshot manifest_version"
    )
    snapshot_sha256 = _digest(
        raw_snapshot["snapshot_sha256"], f"Case {index} snapshot_sha256"
    )
    raw_evidence = payload["expected_evidence"]
    if (
        not isinstance(raw_evidence, Sequence)
        or isinstance(raw_evidence, (str, bytes))
    ):
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} expected_evidence must be a list",
        )
    evidence: list[ExpectedEvidence] = []
    keys: set[tuple[object, ...]] = set()
    for evidence_index, raw_item in enumerate(raw_evidence, start=1):
        item = _parse_evidence(raw_item, index, evidence_index, manifest_version)
        if item.key in keys:
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"Case {index} expected_evidence contains a duplicate unit",
            )
        keys.add(item.key)
        evidence.append(item)
    if answerability == "NO_ANSWER" and evidence:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} is NO_ANSWER but declares expected evidence",
        )
    if answerability == "EVIDENCE" and not evidence:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} is EVIDENCE but has no expected evidence",
        )
    return ExpectedCase(
        case_id=case_id,
        answerability=answerability,
        query_sha256=query_sha256,
        as_of_utc=as_of_utc,
        validity_policy=validity_policy,
        filters=filters,
        k=k,
        batch_id=batch_id,
        manifest_version=manifest_version,
        snapshot_sha256=snapshot_sha256,
        expected_evidence=tuple(evidence),
    )


def _normalize_scope(
    payload: Mapping[str, object], index: int
) -> tuple[str, str, Mapping[str, object], int]:
    """Validate cutoff, policy, k and filters through the shared query contract."""
    try:
        as_of = format_utc(
            parse_utc_timestamp(payload.get("as_of_utc"), f"Case {index} as_of_utc")
        )
    except (BaselineError, ValueError) as error:
        raise _invalid(
            "EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} as_of_utc is invalid"
        ) from error
    policy = payload.get("validity_policy")
    if policy not in VALIDITY_POLICIES:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} validity_policy is unsupported",
        )
    k = payload.get("k")
    if isinstance(k, bool) or not isinstance(k, int):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} k is not an integer")
    filters = payload.get("filters")
    if filters is None:
        filters = {}
    if not isinstance(filters, Mapping):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"Case {index} filters must be an object")
    # Constructing QueryScope reuses the published filter/scope guards. The
    # placeholder text is not stored or hashed by the expected set.
    try:
        scope = QueryScope(
            query_text="private-expected-scope-validation",
            as_of_utc=as_of,
            k=k,
            validity_policy=str(policy),
            filters=filters,
        )
    except (BaselineError, ValueError) as error:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"Case {index} query scope is invalid",
        ) from error
    return as_of, scope.validity_policy, scope.filters, scope.k


def _parse_evidence(
    payload: object, case_index: int, evidence_index: int, case_manifest: str
) -> ExpectedEvidence:
    label = f"Case {case_index} expected_evidence {evidence_index}"
    if not isinstance(payload, Mapping):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} must be an object")
    unknown = set(payload) - _EVIDENCE_FIELDS
    if unknown:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} has unknown fields")
    missing = _EVIDENCE_FIELDS - set(payload)
    if missing:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} is incomplete")
    document_id = payload["document_id"]
    if not isinstance(document_id, str) or _DOCUMENT_ID.fullmatch(document_id) is None:
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} document_id is invalid")
    document_version = payload["document_version"]
    if (
        isinstance(document_version, bool)
        or not isinstance(document_version, int)
        or document_version <= 0
    ):
        raise _invalid(
            "EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} document_version is invalid"
        )
    manifest_version = _text(payload["manifest_version"], f"{label} manifest_version")
    if manifest_version != case_manifest:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"{label} manifest_version differs from the case snapshot",
        )
    content_sha256 = _digest(payload["content_sha256"], f"{label} content_sha256")
    grain = payload["grain"]
    if grain not in GRAIN_VALUES:
        raise _invalid(
            "EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} grain must be DOCUMENT or SPAN"
        )
    byte_start = payload["byte_start"]
    byte_end = payload["byte_end"]
    if grain == "DOCUMENT":
        if byte_start is not None or byte_end is not None:
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"{label} DOCUMENT grain must not declare a span",
            )
    else:
        if (
            isinstance(byte_start, bool)
            or isinstance(byte_end, bool)
            or not isinstance(byte_start, int)
            or not isinstance(byte_end, int)
            or byte_start < 0
            or byte_end <= byte_start
        ):
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"{label} SPAN grain requires byte_start < byte_end and non-negative offsets",
            )
    raw_ids = payload["source_record_ids"]
    if not isinstance(raw_ids, Sequence) or isinstance(raw_ids, (str, bytes)):
        raise _invalid(
            "EXPECTED_SET_INVALID", "EXPECTED_SET", f"{label} source_record_ids must be a list"
        )
    source_record_ids = tuple(
        _text(value, f"{label} source_record_id") for value in raw_ids
    )
    if not source_record_ids or len(set(source_record_ids)) != len(source_record_ids):
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"{label} needs at least one unique source_record_id",
        )
    basis = _text(payload["mapping_basis"], f"{label} mapping_basis")
    if len(basis) < 20:
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            f"{label} mapping_basis must explain the mapping in at least 20 characters",
        )
    return ExpectedEvidence(
        document_id=document_id,
        document_version=document_version,
        manifest_version=manifest_version,
        content_sha256=content_sha256,
        grain=str(grain),
        byte_start=None if grain == "DOCUMENT" else int(byte_start),
        byte_end=None if grain == "DOCUMENT" else int(byte_end),
        source_record_ids=source_record_ids,
        mapping_basis=basis,
    )


def validate_evaluator_mapping(expected_set: ExpectedSet, evaluator_set: object) -> None:
    """Require every private reference to exist in its evaluator expected timeline.

    ``evaluator_set`` is a loaded ``EvaluatorSet`` from
    :mod:`synthetic_incidents.evaluator_cases`. This guard makes the mapping
    traceable to the evaluator set without treating an event reference as a span label.
    """
    cases = getattr(evaluator_set, "cases", None)
    if not isinstance(cases, Sequence):
        raise _invalid(
            "EXPECTED_SET_INVALID",
            "EXPECTED_SET",
            "The evaluator set has no cases",
        )
    references: dict[str, set[str]] = {}
    for case in cases:
        case_id = getattr(case, "case_id", None)
        if not isinstance(case_id, str):
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                "An evaluator case has no case_id",
            )
        references[case_id] = {
            str(reference.source_record_id)
            for reference in getattr(case, "expected_timeline", ())
        }
    for case in expected_set.cases:
        if case.case_id not in references:
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"Expected case {case.case_id} is not an evaluator case",
            )
        known = references[case.case_id]
        for index, evidence in enumerate(case.expected_evidence, start=1):
            unknown = set(evidence.source_record_ids) - known
            if unknown:
                raise _invalid(
                    "EXPECTED_SET_INVALID",
                    "EXPECTED_SET",
                    f"Case {case.case_id} expected_evidence {index} references a source "
                    "record outside the evaluator expected timeline",
                )


def validate_expected_against_snapshot(
    expected_set: ExpectedSet, snapshot: VerifiedSnapshot
) -> None:
    """Check every private unit against a locally verified snapshot.

    This is the guard that turns a hand-written span from a guess into a
    citation: the document key must exist exactly once, the content hash must
    match the verified bytes, and a span must decode as strict UTF-8 inside
    those bytes. It reads only the already verified local snapshot.
    """
    if not isinstance(snapshot, VerifiedSnapshot):
        raise _invalid("EXPECTED_SET_INVALID", "EXPECTED_SET", "A verified snapshot is required")
    for case in expected_set.cases:
        if (
            case.batch_id != snapshot.selector.batch_id
            or case.manifest_version != snapshot.selector.manifest_version
            or case.snapshot_sha256 != snapshot.snapshot_sha256
        ):
            raise _invalid(
                "EXPECTED_SET_INVALID",
                "EXPECTED_SET",
                f"Case {case.case_id} does not match the verified snapshot",
            )
        for index, evidence in enumerate(case.expected_evidence, start=1):
            matches = [
                document
                for document in snapshot.documents
                if document.values["document_id"] == evidence.document_id
                and document.values["document_version"] == evidence.document_version
                and document.values["manifest_version"] == evidence.manifest_version
                and document.content_sha256 == evidence.content_sha256
            ]
            if len(matches) != 1:
                raise _invalid(
                    "EXPECTED_SET_INVALID",
                    "EXPECTED_SET",
                    f"Case {case.case_id} expected_evidence {index} is not one verified document",
                )
            if evidence.grain != "SPAN":
                continue
            assert evidence.byte_start is not None and evidence.byte_end is not None
            content = matches[0].content
            if evidence.byte_end > len(content):
                raise _invalid(
                    "EXPECTED_SET_INVALID",
                    "EXPECTED_SET",
                    f"Case {case.case_id} expected_evidence {index} span exceeds the document",
                )
            try:
                content[evidence.byte_start : evidence.byte_end].decode("utf-8")
            except UnicodeDecodeError as error:
                raise _invalid(
                    "EXPECTED_SET_INVALID",
                    "EXPECTED_SET",
                    f"Case {case.case_id} expected_evidence {index} span is not strict UTF-8",
                ) from error


def _text(value: object, name: str) -> str:
    return text_field(
        value,
        name,
        reason_code="EXPECTED_SET_INVALID",
        stage="EXPECTED_SET",
    )


def _case_id(value: object, name: str) -> str:
    return case_id_field(
        value,
        name,
        reason_code="EXPECTED_SET_INVALID",
        stage="EXPECTED_SET",
    )


def _digest(value: object, name: str) -> str:
    return digest_field(
        value,
        name,
        reason_code="EXPECTED_SET_INVALID",
        stage="EXPECTED_SET",
    )
