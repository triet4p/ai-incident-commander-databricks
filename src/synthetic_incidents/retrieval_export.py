"""Body-free export allowlist for local retrieval scoring.

The export keeps retrieval identity, scope, configuration and hit provenance
needed to score one result. Snippets, bodies, arbitrary metadata and evaluator
fields are dropped so an export can live under the ignored ``data/`` tree
without carrying private truth or untrusted instruction text.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from .retrieval_baseline import (
    BaselineError,
    RETRIEVAL_CONTRACT_VERSION,
    parse_utc_timestamp,
)
from .retrieval_scoring_contract import (
    ENGINE_KINDS,
    REVISION_STATES,
    STATUS_VALUES,
    UNIT_KINDS,
    VALIDITY_POLICIES,
    VALIDITY_STATES,
    case_id_field,
    digest_field,
    invalid as _invalid,
    positive_int_field,
    text_field,
)
from .serialization import format_utc

EXPORT_VERSION = "retrieval-scoring-export-v1"
_DOCUMENT_FIELDS = (
    "document_id",
    "document_version",
    "manifest_version",
    "source_version",
    "content_sha256",
    "uri",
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
_UNIT_FIELDS = (
    "unit_kind",
    "unit_id",
    "unit_config_sha256",
    "byte_start",
    "byte_end",
    "line_start",
    "line_end",
    "section_path",
    "chunk_text_sha256",
)


def export_scoring_result(envelope: Mapping[str, object]) -> dict[str, object]:
    """Copy only the scoring allowlist from one retrieval result envelope.

    Bodies, snippets, arbitrary metadata and evaluator fields are dropped. The
    returned record is safe to place under the ignored ``data/`` tree; it is not
    a shareable artifact by itself because it still contains document keys.
    """
    if not isinstance(envelope, Mapping):
        raise _invalid("EXPORT_INVALID", "EXPORT", "A retrieval envelope must be an object")
    if envelope.get("retrieval_contract_version") != RETRIEVAL_CONTRACT_VERSION:
        raise _invalid(
            "EXPORT_INVALID",
            "EXPORT",
            "The retrieval_contract_version is not supported",
        )
    status = envelope.get("status")
    if status not in STATUS_VALUES:
        raise _invalid("EXPORT_INVALID", "EXPORT", "The result status is not supported")
    engine = _mapping(envelope.get("engine"), "engine")
    snapshot = _mapping(envelope.get("snapshot"), "snapshot")
    query = _mapping(envelope.get("query"), "query")
    unit_config = _mapping(envelope.get("unit_config"), "unit_config")
    ranking = _mapping(envelope.get("ranking"), "ranking")
    hits = envelope.get("hits")
    if not isinstance(hits, Sequence) or isinstance(hits, (str, bytes)):
        raise _invalid("EXPORT_INVALID", "EXPORT", "hits must be a list")
    k = _export_positive_int(envelope.get("k"), "k")
    sanitized_hits = [_export_hit(hit, k) for hit in hits]
    if status == "HIT" and not sanitized_hits:
        raise _invalid("EXPORT_INVALID", "EXPORT", "A HIT result has no hits")
    if status == "EMPTY" and sanitized_hits:
        raise _invalid("EXPORT_INVALID", "EXPORT", "An EMPTY result has hits")
    if status == "ERROR" and sanitized_hits:
        raise _invalid("EXPORT_INVALID", "EXPORT", "An ERROR result has hits")
    ranks = [int(hit["rank"]) for hit in sanitized_hits]
    if len(set(ranks)) != len(ranks) or sorted(ranks) != ranks:
        raise _invalid("EXPORT_INVALID", "EXPORT", "Hit ranks must be unique and ascending")

    engine_kind = engine.get("kind")
    if engine_kind not in ENGINE_KINDS:
        raise _invalid("EXPORT_INVALID", "EXPORT", "The engine kind is not supported")
    sanitized: dict[str, object] = {
        "scoring_export_version": EXPORT_VERSION,
        "retrieval_contract_version": RETRIEVAL_CONTRACT_VERSION,
        "run_id": _export_text(envelope.get("run_id"), "run_id"),
        "engine": {
            "kind": engine_kind,
            "id": _export_text(engine.get("id"), "engine.id"),
            "config_sha256": _export_digest(engine.get("config_sha256"), "engine.config_sha256"),
        },
        "snapshot": {
            "batch_id": _export_text(snapshot.get("batch_id"), "snapshot.batch_id"),
            "manifest_version": _export_text(
                snapshot.get("manifest_version"), "snapshot.manifest_version"
            ),
            "snapshot_sha256": _export_digest(
                snapshot.get("snapshot_sha256"), "snapshot.snapshot_sha256"
            ),
        },
        "query": {
            "query_id": _export_text(query.get("query_id"), "query.query_id"),
            "text_sha256": _export_digest(query.get("text_sha256"), "query.text_sha256"),
        },
        "as_of_utc": format_utc(
            parse_utc_timestamp(envelope.get("as_of_utc"), "as_of_utc")
        ),
        "validity_policy": _export_policy(envelope.get("validity_policy")),
        "filters": _export_filters(envelope.get("filters")),
        "k": k,
        "unit_config": {
            "unit_kind": _export_unit_kind(unit_config.get("unit_kind")),
            "unit_config_sha256": _export_digest(
                unit_config.get("unit_config_sha256"), "unit_config.unit_config_sha256"
            ),
        },
        "ranking": {
            "config_sha256": _export_digest(
                ranking.get("config_sha256"), "ranking.config_sha256"
            ),
            "score_kind": _export_text(ranking.get("score_kind"), "ranking.score_kind"),
        },
        "status": status,
        "reason_codes": _reason_codes(envelope.get("reason_codes")),
        "counts": _export_counts(envelope.get("counts")),
        "hits": sanitized_hits,
    }
    case_id = query.get("case_id")
    if case_id is not None:
        sanitized["query"]["case_id"] = _export_case_id(case_id, "query.case_id")
    return sanitized


def _export_hit(hit: object, k: int) -> dict[str, object]:
    if not isinstance(hit, Mapping):
        raise _invalid("EXPORT_INVALID", "EXPORT", "A hit must be an object")
    rank = _export_positive_int(hit.get("rank"), "hit.rank")
    if rank > k:
        raise _invalid("EXPORT_INVALID", "EXPORT", "A hit rank exceeds k")
    document = _mapping(hit.get("document"), "hit.document")
    unit = _mapping(hit.get("unit"), "hit.unit")
    try:
        for name in ("source_available_at_utc", "valid_from_utc"):
            parse_utc_timestamp(document[name], name)
        if document["valid_to_utc"] is not None:
            parse_utc_timestamp(document["valid_to_utc"], "valid_to_utc")
    except (BaselineError, KeyError) as error:
        raise _invalid("EXPORT_INVALID", "EXPORT", "A hit document timestamp is invalid") from error
    return {
        "rank": rank,
        "score": _optional_number(hit.get("score"), "hit.score"),
        "score_kind": _export_text(hit.get("score_kind"), "hit.score_kind"),
        "score_comparability": _export_text(
            hit.get("score_comparability"), "hit.score_comparability"
        ),
        "document": _pick(document, _DOCUMENT_FIELDS, "hit.document"),
        "unit": _pick(unit, _UNIT_FIELDS, "hit.unit"),
        "validity_state": _export_state(
            hit.get("validity_state"), "hit.validity_state", VALIDITY_STATES
        ),
        "revision_state": _export_state(
            hit.get("revision_state"), "hit.revision_state", REVISION_STATES
        ),
    }


def _pick(value: Mapping[str, object], names: Sequence[str], label: str) -> dict[str, object]:
    try:
        return {name: value[name] for name in names}
    except KeyError as error:
        raise _invalid("EXPORT_INVALID", "EXPORT", f"{label} is missing a required field") from error


def _export_filters(value: object) -> dict[str, object]:
    filters = _mapping(value, "filters")
    return {
        key: filters[key]
        for key in ("service_id", "document_kinds", "topic")
        if key in filters
    }


def _export_counts(value: object) -> dict[str, object]:
    counts = _mapping(value, "counts")
    allowed = (
        "manifest_rows",
        "verified_documents",
        "unverified_documents",
        "merged_replays",
        "available_documents",
        "valid_documents",
        "historical_included",
        "eligible_documents",
        "eligible_units",
        "overlapping_chunks",
        "matched_units",
        "returned",
    )
    result: dict[str, object] = {}
    for key in allowed:
        if key not in counts:
            continue
        number = counts[key]
        if isinstance(number, bool) or not isinstance(number, int) or number < 0:
            raise _invalid("EXPORT_INVALID", "EXPORT", f"count {key} is invalid")
        result[key] = number
    excluded = counts.get("excluded")
    if excluded is not None:
        excluded_map = _mapping(excluded, "counts.excluded")
        result["excluded"] = {
            key: value
            for key, value in excluded_map.items()
            if isinstance(key, str)
            and not isinstance(value, bool)
            and isinstance(value, int)
            and value >= 0
        }
    return result


def _reason_codes(value: object) -> list[str]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise _invalid("EXPORT_INVALID", "EXPORT", "reason_codes must be a list")
    return [_export_text(code, "reason_code") for code in value]


def _mapping(value: object, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise _invalid("EXPORT_INVALID", "EXPORT", f"{name} must be an object")
    return value


def _export_policy(value: object) -> str:
    policy = _export_text(value, "validity_policy")
    if policy not in VALIDITY_POLICIES:
        raise _invalid("EXPORT_INVALID", "EXPORT", "validity_policy is not supported")
    return policy


def _export_unit_kind(value: object) -> str:
    kind = _export_text(value, "unit_config.unit_kind")
    if kind not in UNIT_KINDS:
        raise _invalid("EXPORT_INVALID", "EXPORT", "unit_kind is not supported")
    return kind


def _export_state(value: object, name: str, allowed: frozenset[str]) -> str:
    state = _export_text(value, name)
    if state not in allowed:
        raise _invalid("EXPORT_INVALID", "EXPORT", f"{name} is not supported")
    return state


def _export_text(value: object, name: str) -> str:
    return text_field(
        value,
        name,
        reason_code="EXPORT_INVALID",
        stage="EXPORT",
    )


def _export_case_id(value: object, name: str) -> str:
    return case_id_field(
        value,
        name,
        reason_code="EXPORT_INVALID",
        stage="EXPORT",
    )


def _export_digest(value: object, name: str) -> str:
    return digest_field(
        value,
        name,
        reason_code="EXPORT_INVALID",
        stage="EXPORT",
    )


def _export_positive_int(value: object, name: str) -> int:
    return positive_int_field(
        value,
        name,
        reason_code="EXPORT_INVALID",
        stage="EXPORT",
    )


def _optional_number(value: object, name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _invalid("EXPORT_INVALID", "EXPORT", f"{name} must be a number or null")
    return float(value)


