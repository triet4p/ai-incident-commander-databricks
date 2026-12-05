"""Document-versus-chunk comparison over one frozen retrieval scope.

The comparison changes exactly one factor: the evidence unit kind and its
configuration. Snapshot, question, cutoff, ``k``, filters and the ranking
configuration are checked for equality before any observation is reported.
It records observed keys and counts, not a quality metric, because raw scores
are comparable only inside their own run and overlapping chunks may repeat the
same evidence until the independent scorer deduplicates it.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from hashlib import sha256

from .retrieval_baseline import (
    BaselineError,
    QueryScope,
    parse_utc_timestamp,
    run_baseline,
)
from .retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    ChunkIndex,
    build_chunk_index,
    run_chunk_search,
)
from .retrieval_snapshot import SnapshotError, VerifiedSnapshot
from .serialization import canonical_json, format_utc

_COMPARISON_COUNT_FIELDS = (
    "manifest_rows",
    "verified_documents",
    "unverified_documents",
    "merged_replays",
    "available_documents",
    "valid_documents",
    "historical_included",
    "eligible_documents",
    "excluded",
)


def _config_sha256(config: Mapping[str, object]) -> str:
    return sha256(canonical_json(config).encode("utf-8")).hexdigest()


def _same_scope(
    document_result: Mapping[str, object], chunk_result: Mapping[str, object]
) -> None:
    """Raise unless both envelopes describe the same snapshot, question and scope."""
    for field in (
        "snapshot",
        "query",
        "as_of_utc",
        "validity_policy",
        "filters",
        "k",
        "ranking",
    ):
        if document_result[field] != chunk_result[field]:
            raise ChunkError(
                "COMPARISON_SCOPE_MISMATCH",
                "COMPARISON",
                f"Document and chunk runs differ on {field}",
            )
    document_counts = document_result["counts"]
    chunk_counts = chunk_result["counts"]
    if not isinstance(document_counts, Mapping) or not isinstance(
        chunk_counts, Mapping
    ):
        raise ChunkError(
            "COMPARISON_SCOPE_MISMATCH",
            "COMPARISON",
            "Comparison counts are unavailable",
        )
    for field in _COMPARISON_COUNT_FIELDS:
        if document_counts[field] != chunk_counts[field]:
            raise ChunkError(
                "COMPARISON_SCOPE_MISMATCH",
                "COMPARISON",
                f"Document and chunk eligibility differ on {field}",
            )
    if document_result["engine"]["id"] == chunk_result["engine"]["id"]:
        raise ChunkError(
            "COMPARISON_SCOPE_MISMATCH",
            "COMPARISON",
            "Both runs used the same engine",
        )
    if (
        document_result["unit_config"]["unit_config_sha256"]
        == chunk_result["unit_config"]["unit_config_sha256"]
    ):
        raise ChunkError(
            "COMPARISON_SCOPE_MISMATCH",
            "COMPARISON",
            "Both runs used the same unit configuration",
        )


def _observation(envelope: Mapping[str, object]) -> dict[str, object]:
    """Observed keys only; no raw-score comparison across unit definitions."""
    counts = envelope["counts"]
    if not isinstance(counts, Mapping):
        raise ChunkError(
            "COMPARISON_SCOPE_MISMATCH", "COMPARISON", "Result counts are unavailable"
        )
    hit_keys = (
        "eligible_documents",
        "eligible_units",
        "overlapping_chunks",
        "matched_units",
        "returned",
    )
    units = [
        {
            "rank": hit["rank"],
            "unit_kind": hit["unit"]["unit_kind"],
            "unit_id": hit["unit"]["unit_id"],
            "document_id": hit["document"]["document_id"],
            "document_version": hit["document"]["document_version"],
            "content_sha256": hit["document"]["content_sha256"],
            "byte_start": hit["unit"]["byte_start"],
            "byte_end": hit["unit"]["byte_end"],
            "section_path": hit["unit"]["section_path"],
            "chunk_text_sha256": hit["unit"]["chunk_text_sha256"],
        }
        for hit in envelope["hits"]
    ]
    return {
        "status": envelope["status"],
        "reason_codes": envelope["reason_codes"],
        "counts": {key: counts[key] for key in hit_keys if key in counts},
        "units": units,
    }


def compare_document_and_chunk(
    snapshot: VerifiedSnapshot,
    scope: QueryScope,
    config: ChunkConfig,
    *,
    run_id: str,
    index: ChunkIndex | None = None,
    case_id: str | None = None,
    created_at_utc: str | None = None,
) -> dict[str, object]:
    """Run document and chunk retrieval on one frozen scope and record the delta.

    The comparison changes exactly one factor: the evidence unit kind and its
    configuration. It deliberately reports observed keys and counts, not a
    quality score; raw scores are comparable only inside their own run, and
    overlapping chunks can repeat the same evidence until the independent
    scorer deduplicates it.
    """
    if not isinstance(config, ChunkConfig):
        raise ChunkError("SCOPE_INVALID", "CHUNK", "A ChunkConfig is required")
    created_at = (
        format_utc(parse_utc_timestamp(created_at_utc, "created_at_utc"))
        if created_at_utc is not None
        else format_utc(datetime.now(UTC))
    )
    if index is None:
        index = build_chunk_index(snapshot, config)

    document_result = run_baseline(
        snapshot,
        scope,
        run_id=run_id,
        case_id=case_id,
        created_at_utc=created_at,
    )
    chunk_result = run_chunk_search(
        snapshot,
        scope,
        config,
        run_id=run_id,
        index=index,
        case_id=case_id,
        created_at_utc=created_at,
    )
    _same_scope(document_result, chunk_result)

    same = {
        "snapshot": document_result["snapshot"],
        "query": document_result["query"],
        "as_of_utc": document_result["as_of_utc"],
        "validity_policy": document_result["validity_policy"],
        "filters": document_result["filters"],
        "k": document_result["k"],
        "ranking": document_result["ranking"],
        "eligibility": {
            field: document_result["counts"][field]
            for field in _COMPARISON_COUNT_FIELDS
        },
    }
    changed = {
        "unit_kind": ["DOCUMENT", "CHUNK"],
        "unit_config_sha256": {
            "document": document_result["unit_config"]["unit_config_sha256"],
            "chunk": chunk_result["unit_config"]["unit_config_sha256"],
        },
        "engine_id": [
            document_result["engine"]["id"],
            chunk_result["engine"]["id"],
        ],
        "chunk_config": config.values,
    }
    comparison_identity = {
        "snapshot_sha256": document_result["snapshot"]["snapshot_sha256"],
        "query_id": document_result["query"]["query_id"],
        "as_of_utc": document_result["as_of_utc"],
        "validity_policy": document_result["validity_policy"],
        "filters": document_result["filters"],
        "k": document_result["k"],
        "ranking_config_sha256": document_result["ranking"]["config_sha256"],
        "document_unit_config_sha256": document_result["unit_config"][
            "unit_config_sha256"
        ],
        "chunk_unit_config_sha256": chunk_result["unit_config"][
            "unit_config_sha256"
        ],
    }
    return {
        "comparison": {
            "comparison_id": "cmp1_" + _config_sha256(comparison_identity),
            "frozen_at_utc": created_at,
            "change_log": "UNIT_KIND_ONLY",
            "scoring_status": "STRUCTURAL_ONLY",
            "metrics": "NOT_COMPUTED",
            "note": (
                "Only the evidence unit and its configuration changed. Ranks and "
                "scores are within-run only; this record is not a quality metric, "
                "and overlapping chunks may repeat the same evidence."
            ),
            "same": same,
            "changed": changed,
            "document": _observation(document_result),
            "chunk": _observation(chunk_result),
        },
        "document": document_result,
        "chunk": chunk_result,
    }


def chunk_error_summary(
    error: BaselineError | ChunkError | SnapshotError,
) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    return {
        "status": "ERROR",
        "reason_codes": [error.reason_code],
        "stage": error.stage,
        "hits": [],
    }
