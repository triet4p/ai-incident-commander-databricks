"""Transparent document-level lexical baseline over a verified retrieval snapshot.

The score is deliberately simple: the number of distinct query terms that also
appear in a document body. Metadata never contributes to the score, and a query
with no shared term returns no hits. All eligibility and provenance decisions
come from the already verified snapshot, not from this scoring layer.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from types import MappingProxyType

from .corpus_contracts import RETRIEVAL_DOCUMENT_KINDS
from .retrieval_snapshot import SnapshotError, VerifiedDocument, VerifiedSnapshot
from .serialization import canonical_json, format_utc

RETRIEVAL_CONTRACT_VERSION = "retrieval-evidence-v1"
BASELINE_ENGINE_ID = "local-lexical-document-v1"
VALIDITY_POLICIES = ("CURRENT_AT_AS_OF", "INCLUDE_HISTORICAL")
MAX_QUERY_SET_SIZE = 20

_UNIT_CONFIG: dict[str, str] = {"schema": "retrieval-unit-v1", "unit_kind": "DOCUMENT"}
SCORE_RULE = "distinct_query_terms_in_body"
TOKEN_RULE = "casefold_ascii_alnum_min_3"
RANKING_TIE_BREAK: tuple[str, ...] = (
    "-score",
    "document_id",
    "document_version",
    "content_sha256",
    "byte_start",
    "unit_id",
)
_CASE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_TOKEN = re.compile(r"[a-z0-9]+")


def _config_sha256(config: Mapping[str, object]) -> str:
    return sha256(canonical_json(config).encode("utf-8")).hexdigest()


UNIT_CONFIG_SHA256 = _config_sha256(_UNIT_CONFIG)
RANKING_CONFIG_SHA256 = _config_sha256(
    {
        "score_kind": "LEXICAL",
        "score_rule": SCORE_RULE,
        "tie_break": list(RANKING_TIE_BREAK),
    }
)
BASELINE_CONFIG_SHA256 = _config_sha256(
    {
        "engine_kind": "LOCAL_BASELINE",
        "engine_id": BASELINE_ENGINE_ID,
        "score_kind": "LEXICAL",
        "score_rule": SCORE_RULE,
        "tokenization": TOKEN_RULE,
        "tie_break": list(RANKING_TIE_BREAK),
        "unit_kind": "DOCUMENT",
        "unit_config_sha256": UNIT_CONFIG_SHA256,
        "score_cutoff": None,
    }
)


class BaselineError(RuntimeError):
    """An invalid query scope or query set; messages never contain query text."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


def _invalid_scope(message: str) -> BaselineError:
    return BaselineError("SCOPE_INVALID", "SCOPE", message)


def parse_utc_timestamp(value: object, name: str) -> datetime:
    """Parse an offset-aware UTC timestamp; never assume the machine timezone."""
    if isinstance(value, datetime):
        timestamp = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise _invalid_scope(f"{name} is empty")
        try:
            timestamp = datetime.fromisoformat(text)
        except ValueError:
            raise _invalid_scope(f"{name} is not an ISO-8601 timestamp") from None
    else:
        raise _invalid_scope(f"{name} is not a timestamp")
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise _invalid_scope(f"{name} lacks a UTC offset")
    return timestamp.astimezone(UTC)


def _validate_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise _invalid_scope(f"{name} is empty or invalid")
    return value


def _validate_case_id(value: object) -> str:
    if not isinstance(value, str) or _CASE_ID.fullmatch(value) is None:
        raise _invalid_scope("The query case identifier is invalid")
    return value


def _normalize_filters(value: object) -> dict[str, object]:
    """Keep absent/null service distinct and reject unknown filter shapes."""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise _invalid_scope("Filters must be an object")
    unknown = set(value) - {"service_id", "document_kinds", "topic"}
    if unknown:
        raise _invalid_scope("Filters contain an unsupported field")

    normalized: dict[str, object] = {}
    if "service_id" in value:
        service = value["service_id"]
        if service is not None:
            service = _validate_text(service, "service_id filter")
        normalized["service_id"] = service
    if "document_kinds" in value:
        kinds = value["document_kinds"]
        if isinstance(kinds, (str, bytes)) or not isinstance(kinds, Sequence):
            raise _invalid_scope("document_kinds must be a list")
        if not kinds or any(
            not isinstance(kind, str) or kind not in RETRIEVAL_DOCUMENT_KINDS
            for kind in kinds
        ):
            raise _invalid_scope("document_kinds is outside the allowlist")
        if len(set(kinds)) != len(kinds):
            raise _invalid_scope("document_kinds contains duplicates")
        normalized["document_kinds"] = sorted(kinds)
    if "topic" in value:
        normalized["topic"] = _validate_text(value["topic"], "topic filter")
    return normalized


@dataclass(frozen=True)
class QueryScope:
    """A frozen, normalized query scope shared by every compared configuration."""

    query_text: str
    as_of_utc: str
    k: int
    validity_policy: str = "CURRENT_AT_AS_OF"
    filters: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        text = _validate_text(self.query_text, "Query text")
        as_of = format_utc(parse_utc_timestamp(self.as_of_utc, "as_of_utc"))
        if isinstance(self.k, bool) or not isinstance(self.k, int) or self.k < 1:
            raise _invalid_scope("k must be a positive integer")
        if self.validity_policy not in VALIDITY_POLICIES:
            raise _invalid_scope("validity_policy is unsupported")
        filters = _normalize_filters(self.filters)
        object.__setattr__(self, "query_text", text)
        object.__setattr__(self, "as_of_utc", as_of)
        object.__setattr__(self, "filters", MappingProxyType(filters))

    @property
    def query_id(self) -> str:
        """Identity excludes engine, snapshot and unit configuration."""
        identity = {
            "query_text": self.query_text,
            "as_of_utc": self.as_of_utc,
            "validity_policy": self.validity_policy,
            "filters": dict(self.filters),
            "k": self.k,
        }
        return "q1_" + _config_sha256(identity)

    @property
    def text_sha256(self) -> str:
        return sha256(self.query_text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class BaselineQuery:
    """A question identifier plus local text; no expected evidence is accepted."""

    case_id: str
    text: str


DEMO_QUERIES: tuple[BaselineQuery, ...] = (
    BaselineQuery("synthetic-literal", "checkout latency"),
    BaselineQuery("synthetic-no-match", "shard quorum rebalance"),
    BaselineQuery("synthetic-generic", "runbook onboarding"),
)


def parse_query_set(payload: object) -> tuple[BaselineQuery, ...]:
    """Parse a small local question set without admitting labels or instructions."""
    if not isinstance(payload, Sequence) or isinstance(payload, (str, bytes)):
        raise _invalid_scope("Query set must be a list")
    if not 1 <= len(payload) <= MAX_QUERY_SET_SIZE:
        raise _invalid_scope("Query set size is outside the allowed range")
    queries: list[BaselineQuery] = []
    seen: set[str] = set()
    for item in payload:
        if not isinstance(item, Mapping) or set(item) != {"case_id", "query_text"}:
            raise _invalid_scope("A query entry has unsupported fields")
        case_id = _validate_case_id(item["case_id"])
        if case_id in seen:
            raise _invalid_scope("Query set contains duplicate case identifiers")
        seen.add(case_id)
        queries.append(
            BaselineQuery(case_id, _validate_text(item["query_text"], "Query text"))
        )
    return tuple(queries)


def query_tokens(text: str) -> frozenset[str]:
    return frozenset(
        token for token in _TOKEN.findall(text.casefold()) if len(token) >= 3
    )


def _document_unit(document: VerifiedDocument, text: str) -> dict[str, object]:
    """Derive a DOCUMENT unit id from bytes and config, never from run metadata."""
    byte_end = len(document.content)
    unit_id = "chk1_" + _config_sha256(
        {
            "byte_start": 0,
            "byte_end": byte_end,
            "content_sha256": document.content_sha256,
            "document_id": document.values["document_id"],
            "document_version": document.values["document_version"],
            "manifest_version": document.values["manifest_version"],
            "unit_config_sha256": UNIT_CONFIG_SHA256,
            "unit_kind": "DOCUMENT",
        }
    )
    return {
        "unit_kind": "DOCUMENT",
        "unit_id": unit_id,
        "unit_config_sha256": UNIT_CONFIG_SHA256,
        "byte_start": 0,
        "byte_end": byte_end,
        "line_start": 1,
        "line_end": text.count("\n") + 1,
        "section_path": None,
        "chunk_text_sha256": document.content_sha256,
    }


def _matches_filters(
    values: Mapping[str, object], filters: Mapping[str, object]
) -> bool:
    for name in ("service_id", "topic"):
        if name in filters and values.get(name) != filters[name]:
            return False
    if "document_kinds" not in filters:
        return True
    return values.get("document_kind") in filters["document_kinds"]


def document_fields(document: VerifiedDocument) -> dict[str, object]:
    values = document.values
    fields = (
        "document_id",
        "document_version",
        "manifest_version",
        "source_version",
        "document_kind",
        "service_id",
        "topic",
        "valid_from_utc",
        "valid_to_utc",
        "source_available_at_utc",
        "source_name",
        "source_record_id",
        "source_batch_id",
        "payload_sha256",
    )
    result = {name: values[name] for name in fields}
    result["content_sha256"] = document.content_sha256
    result["uri"] = document.uri
    return result


@dataclass(frozen=True)
class EligibleDocument:
    """A verified document that passed availability, validity and scope filters."""

    document: VerifiedDocument
    validity_state: str
    revision_state: str


@dataclass(frozen=True)
class Eligibility:
    """Pre-ranking selection shared by every evidence unit kind."""

    available_documents: int
    valid_documents: int
    historical_included: int
    excluded: Mapping[str, int]
    documents: tuple[EligibleDocument, ...]


def select_eligible_documents(
    snapshot: VerifiedSnapshot, scope: QueryScope
) -> Eligibility:
    """Apply availability, validity, then filters once, in contract order.

    Every retrieval configuration must start from this same candidate set; the
    unit kind changes how eligible documents are cut into evidence, not which
    documents or revisions are in scope.
    """
    if not isinstance(scope, QueryScope):
        raise _invalid_scope("A normalized QueryScope is required")
    as_of = parse_utc_timestamp(scope.as_of_utc, "as_of_utc")

    excluded = {
        "NOT_YET_AVAILABLE": 0,
        "NOT_YET_VALID": 0,
        "EXPIRED": 0,
        "FILTERED": 0,
    }
    available = 0
    valid = 0
    historical = 0
    candidates: list[EligibleDocument] = []
    for document in snapshot.documents:
        values = document.values
        if parse_utc_timestamp(values["source_available_at_utc"], "availability") > as_of:
            excluded["NOT_YET_AVAILABLE"] += 1
            continue
        available += 1
        if parse_utc_timestamp(values["valid_from_utc"], "valid_from_utc") > as_of:
            excluded["NOT_YET_VALID"] += 1
            continue
        valid_to = values["valid_to_utc"]
        expired = valid_to is not None and as_of >= parse_utc_timestamp(
            valid_to, "valid_to_utc"
        )
        if expired and scope.validity_policy == "CURRENT_AT_AS_OF":
            excluded["EXPIRED"] += 1
            continue
        valid += 1
        if not _matches_filters(values, scope.filters):
            excluded["FILTERED"] += 1
            continue
        if expired:
            historical += 1
        candidates.append(
            EligibleDocument(
                document=document,
                validity_state="EXPIRED" if expired else "CURRENT",
                revision_state="HISTORICAL" if expired else "CLEAN",
            )
        )
    return Eligibility(
        available_documents=available,
        valid_documents=valid,
        historical_included=historical,
        excluded=MappingProxyType(excluded),
        documents=tuple(candidates),
    )


def run_baseline(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    *,
    run_id: str,
    case_id: str | None = None,
    created_at_utc: str | None = None,
) -> dict[str, object]:
    """Rank verified documents with an explicit score and contract tie-break.

    ``PARTIAL`` snapshots may contribute hits from verified documents only, but
    they are never presented as complete results. No match is `EMPTY`; neither a
    low score nor a filter is allowed to manufacture a result.
    """
    if not isinstance(scope, QueryScope):
        raise _invalid_scope("A normalized QueryScope is required")
    if not isinstance(run_id, str) or not run_id.strip():
        raise _invalid_scope("run_id is empty")
    if case_id is not None:
        case_id = _validate_case_id(case_id)
    created_at = (
        format_utc(parse_utc_timestamp(created_at_utc, "created_at_utc"))
        if created_at_utc is not None
        else format_utc(datetime.now(UTC))
    )
    eligibility = select_eligible_documents(snapshot, scope)
    excluded = eligibility.excluded

    query_terms = query_tokens(scope.query_text)
    scored: list[tuple[int, VerifiedDocument, dict[str, object], str, str]] = []
    for candidate in eligibility.documents:
        document = candidate.document
        text = document.content.decode("utf-8")
        score = len(query_terms & query_tokens(text))
        if score == 0:
            continue
        scored.append(
            (
                score,
                document,
                _document_unit(document, text),
                candidate.validity_state,
                candidate.revision_state,
            )
        )
    scored.sort(
        key=lambda item: (
            -item[0],
            str(item[1].values["document_id"]),
            int(item[1].values["document_version"]),
            str(item[1].content_sha256),
            int(item[2]["byte_start"]),
            str(item[2]["unit_id"]),
        )
    )

    hits: list[dict[str, object]] = []
    for rank, (score, document, unit, validity_state, revision_state) in enumerate(
        scored[: scope.k], start=1
    ):
        hits.append(
            {
                "rank": rank,
                "score": score,
                "score_kind": "LEXICAL",
                "score_comparability": "WITHIN_RUN_ONLY",
                "document": document_fields(document),
                "unit": unit,
                "validity_state": validity_state,
                "revision_state": revision_state,
            }
        )

    reason_codes: list[str] = []
    if snapshot.unverified:
        reason_codes.append("DOCUMENT_UNVERIFIED")
    if not hits:
        if eligibility.valid_documents == 0:
            reason_codes.append("NO_ELIGIBLE_DOCUMENTS")
        elif not eligibility.documents and excluded["FILTERED"]:
            reason_codes.append("ALL_FILTERED_OUT")
        else:
            reason_codes.append("NO_MATCH")
    status = "PARTIAL" if snapshot.unverified else ("HIT" if hits else "EMPTY")

    query_fields: dict[str, object] = {
        "query_id": scope.query_id,
        "text_sha256": scope.text_sha256,
    }
    if case_id is not None:
        query_fields["case_id"] = case_id
    return {
        "retrieval_contract_version": RETRIEVAL_CONTRACT_VERSION,
        "run_id": run_id,
        "engine": {
            "kind": "LOCAL_BASELINE",
            "id": BASELINE_ENGINE_ID,
            "config_sha256": BASELINE_CONFIG_SHA256,
        },
        "snapshot": {
            "batch_id": snapshot.selector.batch_id,
            "manifest_version": snapshot.selector.manifest_version,
            "snapshot_sha256": snapshot.snapshot_sha256,
        },
        "query": query_fields,
        "as_of_utc": scope.as_of_utc,
        "validity_policy": scope.validity_policy,
        "filters": dict(scope.filters),
        "k": scope.k,
        "unit_config": {
            "unit_kind": "DOCUMENT",
            "unit_config_sha256": UNIT_CONFIG_SHA256,
        },
        "ranking": {
            "config_sha256": RANKING_CONFIG_SHA256,
            "score_kind": "LEXICAL",
        },
        "created_at_utc": created_at,
        "status": status,
        "reason_codes": reason_codes,
        "counts": {
            "manifest_rows": len(snapshot.documents) + len(snapshot.unverified),
            "verified_documents": len(snapshot.documents),
            "unverified_documents": len(snapshot.unverified),
            "merged_replays": snapshot.merged_replays,
            "available_documents": eligibility.available_documents,
            "valid_documents": eligibility.valid_documents,
            "historical_included": eligibility.historical_included,
            "eligible_documents": len(eligibility.documents),
            "eligible_units": len(eligibility.documents),
            "matched_units": len(scored),
            "returned": len(hits),
            "excluded": dict(excluded),
        },
        "hits": hits,
        "unverified": [
            {
                "document_id": item.document_id,
                "document_version": item.document_version,
                "stage": item.stage,
                "reason_code": item.reason_code,
            }
            for item in snapshot.unverified
        ],
    }


def error_summary(error: BaselineError | SnapshotError) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    return {
        "status": "ERROR",
        "reason_codes": [error.reason_code],
        "stage": error.stage,
        "hits": [],
    }
