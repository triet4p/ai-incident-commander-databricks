"""The read-only ``search_evidence`` adapter for the pinned local baseline.

This module wraps the S03 path rather than reimplementing it: the snapshot is
already verified by S03, eligibility comes from its pre-ranking filter, and
rank/unit ids come from its lexical chunk search.  The adapter adds the
investigation-scope guards, revision-conflict isolation and a closed envelope.
Nothing here falls back to another document, table, cutoff or engine when a
candidate is rejected.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import cast

from pydantic import BaseModel, ConfigDict, Field, model_validator

from synthetic_incidents.corpus_contracts import RETRIEVAL_DOCUMENT_KINDS
from synthetic_incidents.retrieval_baseline import (
    RANKING_CONFIG_SHA256,
    BaselineError,
    EligibleDocument,
    QueryScope,
)
from synthetic_incidents.retrieval_chunking import (
    CHUNK_ENGINE_ID,
    RANKING_TIE_BREAK,
    SCORE_RULE,
    TOKEN_RULE,
    ChunkConfig,
    ChunkIndex,
    build_chunk_index,
    run_chunk_search,
)
from synthetic_incidents.retrieval_filters import filter_candidates
from synthetic_incidents.retrieval_snapshot import SnapshotError, VerifiedSnapshot
from synthetic_incidents.serialization import canonical_json, format_utc

from .envelope import ReasonCode, ToolStatus
from .retrieval_evidence import (
    RetrievalCounts,
    RetrievalEnvelope,
    RetrievalHit,
    RetrievalLimits,
    RevisionState,
    ValidityState,
    ordered_reasons,
)
from .retrieval_source import RetrievalSource
from .scope import InvestigationScope, require_utc

SEARCH_REASON_BY_SNAPSHOT = {
    "SNAPSHOT_EMPTY": ReasonCode.SNAPSHOT_EMPTY,
    "SNAPSHOT_NOT_FOUND": ReasonCode.SNAPSHOT_NOT_FOUND,
    "SNAPSHOT_DUPLICATE_KEY": ReasonCode.SNAPSHOT_DRIFT,
    "SNAPSHOT_KIND_NOT_ALLOWED": ReasonCode.SNAPSHOT_KIND_NOT_ALLOWED,
    "SNAPSHOT_REVISION_MISMATCH": ReasonCode.SNAPSHOT_REVISION_MISMATCH,
    "SNAPSHOT_PROVENANCE_INVALID": ReasonCode.SNAPSHOT_DRIFT,
    "SNAPSHOT_SCHEMA_INVALID": ReasonCode.SNAPSHOT_DRIFT,
    "SNAPSHOT_DRIFT": ReasonCode.SNAPSHOT_DRIFT,
    "URI_OUT_OF_SCOPE": ReasonCode.URI_OUT_OF_SCOPE,
    "URI_MISMATCH": ReasonCode.URI_MISMATCH,
    "DOCUMENT_UNVERIFIED": ReasonCode.DOCUMENT_UNVERIFIED,
    "REVISION_CONFLICT": ReasonCode.REVISION_CONFLICT,
    "SCOPE_INVALID": ReasonCode.SCOPE_INVALID,
}
_EXCLUDED_KEYS = ("NOT_YET_AVAILABLE", "NOT_YET_VALID", "EXPIRED", "FILTERED")
_EMPTY_REASONS = {
    "NO_ELIGIBLE_DOCUMENTS": ReasonCode.NO_ELIGIBLE_DOCUMENTS,
    "ALL_FILTERED_OUT": ReasonCode.ALL_FILTERED_OUT,
    "NO_MATCH": ReasonCode.NO_MATCH,
}


class ArgsRejected(ValueError):
    """Invalid closed arguments carrying a contract reason code."""

    def __init__(self, reason: ReasonCode, message: str) -> None:
        super().__init__(message)
        self.reason = reason


class SearchQueryArgs(BaseModel):
    """Model-proposed arguments; every field is a value, never a directive."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    query_text: str = Field(min_length=1, max_length=512)
    document_kinds: tuple[str, ...] | None = None
    service_id_present: bool = False
    service_id: str | None = None
    topic: str | None = None
    k: int = Field(default=3, ge=1)

    @model_validator(mode="after")
    def _filters_are_well_formed(self) -> SearchQueryArgs:
        if not self.query_text.strip() or "\x00" in self.query_text:
            raise ValueError("query_text is empty or invalid")
        if self.document_kinds is not None:
            if not self.document_kinds:
                raise ValueError("document_kinds must be omitted or non-empty")
            if len(set(self.document_kinds)) != len(self.document_kinds):
                raise ValueError("document_kinds must not repeat a value")
            if not set(self.document_kinds) <= set(RETRIEVAL_DOCUMENT_KINDS):
                raise ValueError("document_kinds is outside the allowlist")
        if (
            self.service_id_present
            and self.service_id is not None
            and not self.service_id
        ):
            raise ValueError("service_id cannot be an empty string")
        if self.topic is not None and (not self.topic or "\x00" in self.topic):
            raise ValueError("topic is empty or invalid")
        return self

    def filters(self) -> dict[str, object]:
        """Absent service means no filter; explicit null means unassigned only."""
        values: dict[str, object] = {}
        if self.document_kinds is not None:
            values["document_kinds"] = sorted(self.document_kinds)
        if self.service_id_present:
            values["service_id"] = self.service_id
        if self.topic is not None:
            values["topic"] = self.topic
        return values

    @classmethod
    def from_mapping(
        cls, value: Mapping[str, object], *, max_search_k: int
    ) -> SearchQueryArgs:
        """Convert a proposed JSON object without forwarding unknown keys."""
        allowed = {"query_text", "document_kinds", "service_id", "topic", "k"}
        if not isinstance(value, Mapping) or set(value) - allowed:
            raise ArgsRejected(ReasonCode.ARGS_INVALID, "unknown search argument")
        prepared: dict[str, object] = {}
        if "query_text" not in value:
            raise ArgsRejected(ReasonCode.ARGS_INVALID, "query_text is required")
        query_text = value["query_text"]
        if not isinstance(query_text, str):
            raise ArgsRejected(ReasonCode.ARGS_INVALID, "query_text must be a string")
        prepared["query_text"] = query_text
        if "document_kinds" in value:
            kinds = value["document_kinds"]
            if isinstance(kinds, (str, bytes)) or not isinstance(kinds, Sequence):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "document_kinds must be an array"
                )
            prepared["document_kinds"] = tuple(kinds)
        if "service_id" in value:
            service = value["service_id"]
            if service is not None and not isinstance(service, str):
                raise ArgsRejected(
                    ReasonCode.ARGS_INVALID, "service_id must be a string or null"
                )
            prepared["service_id"] = service
            prepared["service_id_present"] = True
        if "topic" in value:
            topic = value["topic"]
            if not isinstance(topic, str):
                raise ArgsRejected(ReasonCode.ARGS_INVALID, "topic must be a string")
            prepared["topic"] = topic
        if "k" in value:
            k = value["k"]
            if not isinstance(k, int) or isinstance(k, bool):
                raise ArgsRejected(ReasonCode.ARGS_INVALID, "k must be an integer")
            prepared["k"] = k
        try:
            args = cls.model_validate(prepared)
        except ValueError as error:
            raise ArgsRejected(
                ReasonCode.ARGS_INVALID, "search arguments are invalid"
            ) from error
        if args.k > min(max_search_k, 3):
            raise ArgsRejected(ReasonCode.ARGS_INVALID, "k exceeds the applied cap")
        return args


class SearchReadConfig(BaseModel):
    """Runtime-owned budgets and the pinned chunking configuration."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_search_k: int = Field(default=3, ge=1, le=3)
    max_unit_bytes: int = Field(default=16384, ge=1)
    chunk_config: ChunkConfig = Field(default_factory=ChunkConfig)


def _engine_config_sha256(config: ChunkConfig) -> str:
    """Mirror S03's published engine config; any drift fails closed."""
    values = {
        "engine_kind": "LOCAL_CHUNK",
        "engine_id": CHUNK_ENGINE_ID,
        "score_kind": "LEXICAL",
        "score_rule": SCORE_RULE,
        "tokenization": TOKEN_RULE,
        "tie_break": list(RANKING_TIE_BREAK),
        "unit_kind": "CHUNK",
        "unit_config_sha256": config.unit_config_sha256,
        "strategy": config.strategy,
        "max_bytes": config.max_bytes,
        "overlap_bytes": config.overlap_bytes,
        "boundary": config.boundary,
        "score_cutoff": None,
    }
    return hashlib.sha256(canonical_json(values).encode("utf-8")).hexdigest()


class SearchEvidenceAdapter:
    """Turn one validated call into eligible, provenance-bearing hit pointers."""

    def __init__(
        self,
        source: RetrievalSource,
        config: SearchReadConfig | None = None,
    ) -> None:
        self._source = source
        self._config = config or SearchReadConfig()

    def search_from_mapping(
        self,
        *,
        scope: InvestigationScope,
        args_mapping: Mapping[str, object],
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> RetrievalEnvelope:
        """Validate the proposed call before any snapshot or byte read."""
        created = require_utc(created_at_utc or datetime.now(UTC), "created_at_utc")
        try:
            args = SearchQueryArgs.from_mapping(
                args_mapping, max_search_k=self._config.max_search_k
            )
        except ArgsRejected as error:
            return self._error(
                scope, call_id, created, None, error.reason, "ARGS_INVALID"
            )
        return self.search(
            scope=scope, args=args, call_id=call_id, created_at_utc=created
        )

    def search(
        self,
        *,
        scope: InvestigationScope,
        args: SearchQueryArgs,
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> RetrievalEnvelope:
        """Search one pinned snapshot; ineligible candidates never enter hits."""
        created = require_utc(created_at_utc or datetime.now(UTC), "created_at_utc")
        config = self._config
        limits = RetrievalLimits(
            max_search_k=config.max_search_k,
            max_unit_bytes=config.max_unit_bytes,
            requested_k=args.k,
            engine_kind=scope.retrieval_engine.kind,
        )

        def fail(reason: ReasonCode, error_class: str) -> RetrievalEnvelope:
            return self._error(scope, call_id, created, args, reason, error_class)

        if not call_id.strip():
            return fail(ReasonCode.ARGS_INVALID, "INVALID_CALL_ID")
        if scope.native_retrieval:
            return fail(ReasonCode.NATIVE_GUARD_FAILED, "NATIVE_NOT_ENABLED")
        if scope.validity_policy not in {"CURRENT_AT_AS_OF", "INCLUDE_HISTORICAL"}:
            return fail(ReasonCode.SCOPE_INVALID, "VALIDITY_POLICY_INVALID")
        if (
            args.service_id_present
            and args.service_id is not None
            and args.service_id not in scope.service_scope
        ):
            return fail(ReasonCode.SCOPE_DENIED, "SERVICE_OUT_OF_SCOPE")
        engine = scope.retrieval_engine
        if (
            engine.kind != "LOCAL_CHUNK"
            or engine.id != CHUNK_ENGINE_ID
            or engine.schema_name != "retrieval-engine-v1"
            or engine.config_sha256 != _engine_config_sha256(config.chunk_config)
            or config.chunk_config.unit_config_sha256 != scope.unit_config_sha256
            or RANKING_CONFIG_SHA256 != scope.ranking_config_sha256
        ):
            return fail(ReasonCode.SCOPE_DENIED, "ENGINE_CONFIG_MISMATCH")

        try:
            snapshot = self._source.verified_snapshot(scope)
        except SnapshotError as error:
            reason = SEARCH_REASON_BY_SNAPSHOT.get(
                error.reason_code, ReasonCode.ENGINE_FAILURE
            )
            return fail(reason, "SNAPSHOT_GUARD_FAILED")
        except Exception as error:  # noqa: BLE001 - a source may raise any I/O error
            del error  # raw exceptions can quote metadata; only the class is kept
            return fail(ReasonCode.READ_FAILED, "SOURCE_ERROR")
        if (
            snapshot.selector.batch_id != scope.batch_id
            or snapshot.selector.manifest_version != scope.manifest_version
            or snapshot.snapshot_sha256 != scope.retrieval_snapshot_sha256
        ):
            return fail(ReasonCode.SNAPSHOT_DRIFT, "SNAPSHOT_DRIFT")

        query_scope = QueryScope(
            query_text=args.query_text,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            k=args.k,
            validity_policy=scope.validity_policy,
            filters=args.filters(),
        )
        try:
            outcome = filter_candidates(snapshot, query_scope)
            eligible_keys = set(outcome.eligible_keys)
        except (BaselineError, ValueError, TypeError) as error:
            del error
            return fail(ReasonCode.SCOPE_INVALID, "QUERY_SCOPE_INVALID")

        conflict_ids, conflict_rows = self._conflict_documents(
            outcome.eligibility.documents
        )
        unverified_conflicts = sum(
            1 for item in snapshot.unverified if item.reason_code == "REVISION_CONFLICT"
        )
        unverified_other = len(snapshot.unverified) - unverified_conflicts
        safe_documents = tuple(
            document
            for document in snapshot.documents
            if document.document_key in eligible_keys
            and document.values["document_id"] not in conflict_ids
        )
        safe_snapshot = VerifiedSnapshot(
            selector=snapshot.selector,
            status=snapshot.status,
            snapshot_sha256=snapshot.snapshot_sha256,
            documents=safe_documents,
            unverified=snapshot.unverified,
            merged_replays=snapshot.merged_replays,
        )
        try:
            index = build_chunk_index(safe_snapshot, config.chunk_config)
            result = run_chunk_search(
                safe_snapshot,
                query_scope,
                config.chunk_config,
                run_id=call_id,
                index=index,
                created_at_utc=format_utc(created),
            )
        except Exception as error:  # noqa: BLE001 - a guard error may be any type
            del error
            return fail(ReasonCode.ENGINE_FAILURE, "ENGINE_FAILURE")

        raw_hits = cast(Sequence[Mapping[str, object]], result.get("hits", ()))
        hits, dropped = self._verified_hits(
            raw_hits, safe_snapshot, index, eligible_keys
        )
        eligible_units = sum(len(chunks) for chunks in index.by_revision.values())
        source_excluded = cast(Mapping[str, int], outcome.counts["excluded"])
        excluded = {name.lower(): int(source_excluded[name]) for name in _EXCLUDED_KEYS}
        excluded["conflict"] = conflict_rows + unverified_conflicts
        excluded["unverified"] = unverified_other + dropped
        coverage_complete = (
            not snapshot.unverified
            and not conflict_ids
            and dropped == 0
            and result.get("status") != "PARTIAL"
        )
        counts = RetrievalCounts(
            k=args.k,
            candidates_before_as_of=len(snapshot.documents) + len(snapshot.unverified),
            manifest_rows=len(snapshot.documents) + len(snapshot.unverified),
            verified_documents=len(snapshot.documents),
            available_documents=cast(int, outcome.counts["available_documents"]),
            eligible_documents=len(eligible_keys) - conflict_rows,
            eligible_units=eligible_units,
            matched_units=cast(
                int, cast(Mapping[str, object], result["counts"])["matched_units"]
            ),
            returned=len(hits),
            excluded=excluded,
            coverage_complete=coverage_complete,
        )
        reasons: set[ReasonCode] = set()
        if unverified_conflicts or conflict_rows:
            reasons.add(ReasonCode.REVISION_CONFLICT)
        if unverified_other or dropped:
            reasons.add(ReasonCode.DOCUMENT_UNVERIFIED)
        if not coverage_complete and not reasons:
            reasons.add(ReasonCode.COVERAGE_UNPROVEN)
        if not hits and not reasons:
            for code in outcome.reason_codes:
                mapped = _EMPTY_REASONS.get(code)
                if mapped is not None:
                    reasons.add(mapped)
            # Eligible candidates exist but none matched: an authoritative
            # empty result, not an error and not an over-filtered scope.
            if not reasons:
                reasons.add(ReasonCode.NO_MATCH)
        partial_reasons = reasons & {
            ReasonCode.REVISION_CONFLICT,
            ReasonCode.DOCUMENT_UNVERIFIED,
            ReasonCode.COVERAGE_UNPROVEN,
        }
        if partial_reasons:
            status = ToolStatus.PARTIAL
        elif hits:
            status = ToolStatus.HIT
        else:
            status = ToolStatus.EMPTY
        return RetrievalEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=status,
            reason_codes=ordered_reasons(reasons),
            counts=counts,
            limits=limits,
            snapshot={
                "batch_id": snapshot.selector.batch_id,
                "manifest_version": snapshot.selector.manifest_version,
                "snapshot_sha256": snapshot.snapshot_sha256,
            },
            query={
                "query_id": query_scope.query_id,
                "text_sha256": query_scope.text_sha256,
            },
            unit_config=dict(config.chunk_config.values),
            ranking_config_sha256=RANKING_CONFIG_SHA256,
            validity_policy=scope.validity_policy,
            native_retrieval=False,
            hits=hits,
            usage={
                "manifest_rows": counts.manifest_rows,
                "hits_returned": len(hits),
                "hits_dropped": dropped,
            },
        )

    @staticmethod
    def _conflict_documents(
        documents: Sequence[EligibleDocument],
    ) -> tuple[frozenset[object], int]:
        """Isolate overlapping *current* revisions before any unit is ranked."""
        current_versions: dict[object, set[object]] = {}
        for candidate in documents:
            if candidate.validity_state != "CURRENT":
                continue
            values = candidate.document.values
            current_versions.setdefault(values["document_id"], set()).add(
                values["document_version"]
            )
        conflicts = frozenset(
            doc_id for doc_id, versions in current_versions.items() if len(versions) > 1
        )
        rows = sum(
            1
            for candidate in documents
            if candidate.document.values["document_id"] in conflicts
        )
        return conflicts, rows

    @staticmethod
    def _verified_hits(
        raw_hits: Sequence[Mapping[str, object]],
        snapshot: VerifiedSnapshot,
        index: ChunkIndex,
        eligible_keys: frozenset[tuple[object, ...]] | set[tuple[object, ...]],
    ) -> tuple[tuple[RetrievalHit, ...], int]:
        """Recheck every ranked pointer against verified bytes and eligibility."""
        by_revision = {
            document.revision_key: document for document in snapshot.documents
        }
        accepted: list[RetrievalHit] = []
        dropped = 0
        for raw in raw_hits:
            hit = RetrievalHit.from_mapping(raw)
            document = by_revision.get(hit.revision_key())
            chunks = index.by_revision.get(hit.revision_key(), ())
            chunk = next(
                (item for item in chunks if item.unit_id == hit.evidence_key), None
            )
            valid = (
                hit.document_key() in eligible_keys
                and document is not None
                and chunk is not None
                and hit.revision_state is not RevisionState.CONFLICT
                and hit.validity_state is not ValidityState.NOT_YET_VALID
                and 0 <= chunk.byte_start < chunk.byte_end <= len(document.content)
                and hit.document["content_sha256"] == document.content_sha256
                and hit.unit["chunk_text_sha256"] == chunk.text_sha256
                and hashlib.sha256(
                    document.content[chunk.byte_start : chunk.byte_end]
                ).hexdigest()
                == chunk.text_sha256
            )
            if not valid:
                dropped += 1
                continue
            accepted.append(hit)
        return tuple(accepted), dropped

    def _error(
        self,
        scope: InvestigationScope,
        call_id: str,
        created: datetime,
        args: SearchQueryArgs | None,
        reason: ReasonCode,
        error_class: str,
    ) -> RetrievalEnvelope:
        """A rejected call yields no hits and no citation, with full counters."""
        config = self._config
        k = args.k if args is not None else 0
        limits = RetrievalLimits(
            max_search_k=config.max_search_k,
            max_unit_bytes=config.max_unit_bytes,
            requested_k=k,
            engine_kind=scope.retrieval_engine.kind,
        )
        excluded = {name.lower(): 0 for name in _EXCLUDED_KEYS}
        excluded.update({"conflict": 0, "unverified": 0})
        counts = RetrievalCounts(
            k=k,
            candidates_before_as_of=0,
            manifest_rows=0,
            verified_documents=0,
            available_documents=0,
            eligible_documents=0,
            eligible_units=0,
            matched_units=0,
            returned=0,
            excluded=excluded,
            coverage_complete=False,
        )
        return RetrievalEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=ToolStatus.ERROR,
            reason_codes=(reason,),
            counts=counts,
            limits=limits,
            snapshot={
                "batch_id": scope.batch_id,
                "manifest_version": scope.manifest_version,
                "snapshot_sha256": scope.retrieval_snapshot_sha256,
            },
            query={},
            unit_config=dict(config.chunk_config.values),
            ranking_config_sha256=RANKING_CONFIG_SHA256,
            validity_policy=scope.validity_policy,
            native_retrieval=False,
            error_class=error_class,
        )
