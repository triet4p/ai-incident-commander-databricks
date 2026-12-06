"""Two independent guards for optional native retrieval candidates.

Guard (a), readiness/freshness, runs before any query.  Guard (b), application
as-of, treats the native result as *candidates only*: eligibility, revision
conflicts, byte spans and hashes are rebuilt from the pinned, verified S03
snapshot.  A candidate is never quoted, promoted to evidence or sent to a
model; only trusted pointers derived from the snapshot can leave this module.

The native branch is opt-in and off by default.  This module performs no
Databricks call and no model call: a runtime supplies the observation and a
read-only candidate source, which tests replace with inline fixtures.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from synthetic_incidents.retrieval_baseline import (
    RANKING_CONFIG_SHA256,
    QueryScope,
    document_fields,
    parse_utc_timestamp,
)
from synthetic_incidents.retrieval_chunking import (
    CHUNK_ENGINE_ID,
    build_chunk_index,
    chunk_unit_fields,
)
from synthetic_incidents.retrieval_filters import filter_candidates
from synthetic_incidents.retrieval_snapshot import SnapshotError, VerifiedSnapshot
from synthetic_incidents.serialization import format_utc

from .envelope import ReasonCode, ToolStatus
from .native_candidates import (
    NativeCandidate,
    NativeCandidateSource,
    NativeQueryRequest,
    NativeRejection,
)
from .native_policy import (
    NativeBranchPolicy,
    NativeReadinessObservation,
    ReadinessResult,
    check_readiness,
)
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
from .retrieval_tool import (
    ArgsRejected,
    SearchQueryArgs,
    SearchReadConfig,
    _engine_config_sha256,
)
from .scope import InvestigationScope, require_utc

NATIVE_ENGINE_KIND = "NATIVE_AI_SEARCH"
_EXCLUDED_KEYS = ("NOT_YET_AVAILABLE", "NOT_YET_VALID", "EXPIRED", "FILTERED")


@dataclass(frozen=True)
class TrustedUnit:
    """A unit rebuilt from verified snapshot bytes, never from a native hit."""

    document: Mapping[str, object]
    unit: Mapping[str, object]
    document_key: tuple[object, ...]
    validity_state: ValidityState
    revision_state: RevisionState


@dataclass(frozen=True)
class EligibleUnitSet:
    """The only set a native candidate may be matched against."""

    by_id: Mapping[str, TrustedUnit]
    eligible_unit_ids: frozenset[str]
    eligible_keys: frozenset[tuple[object, ...]]
    conflict_ids: frozenset[object]
    eligible_documents: int
    eligible_units: int
    conflict_rows: int
    unverified: int
    excluded: Mapping[str, int]
    excluded_reasons: tuple[str, ...]
    manifest_rows: int
    verified_documents: int
    available_documents: int

    @property
    def coverage_complete(self) -> bool:
        return self.unverified == 0 and not self.conflict_ids


@dataclass(frozen=True)
class NativeGuardResult:
    """Closed result plus diagnostics; raw candidates are not stored here."""

    envelope: RetrievalEnvelope
    readiness: ReadinessResult
    candidates_before: int
    accepted: int
    rejected: Mapping[str, int]
    top_k_all_filtered: bool
    query_calls: int

    def mapping(self) -> dict[str, object]:
        return {
            "status": self.envelope.status.value,
            "reason_codes": [code.value for code in self.envelope.reason_codes],
            "readiness": self.readiness.mapping(),
            "candidates_before": self.candidates_before,
            "accepted": self.accepted,
            "rejected": dict(sorted(self.rejected.items())),
            "top_k_all_filtered": self.top_k_all_filtered,
            "query_calls": self.query_calls,
            "envelope_sha256": self.envelope.result_envelope_sha256,
        }


class NativeEvidenceGuard:
    """Run the two guards in order and emit the same envelope shape as T04."""

    def __init__(self, config: SearchReadConfig | None = None) -> None:
        self._config = config or SearchReadConfig()

    def guard_from_mapping(
        self,
        *,
        scope: InvestigationScope,
        args_mapping: Mapping[str, object],
        policy: NativeBranchPolicy,
        observation: NativeReadinessObservation,
        candidate_source: NativeCandidateSource,
        retrieval_source: RetrievalSource,
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> NativeGuardResult:
        """Validate closed arguments before policy, query or snapshot reads."""
        created = require_utc(created_at_utc or datetime.now(), "created_at_utc")
        try:
            args = SearchQueryArgs.from_mapping(
                args_mapping, max_search_k=self._config.max_search_k
            )
        except ArgsRejected as error:
            return self._error(
                scope, call_id, created, None, error.reason, "ARGS_INVALID"
            )
        return self.guard(
            scope=scope,
            args=args,
            policy=policy,
            observation=observation,
            candidate_source=candidate_source,
            retrieval_source=retrieval_source,
            call_id=call_id,
            created_at_utc=created,
        )

    def guard(
        self,
        *,
        scope: InvestigationScope,
        args: SearchQueryArgs,
        policy: NativeBranchPolicy,
        observation: NativeReadinessObservation,
        candidate_source: NativeCandidateSource,
        retrieval_source: RetrievalSource,
        call_id: str,
        created_at_utc: datetime | None = None,
    ) -> NativeGuardResult:
        """Readiness first, then candidates, then trusted application as-of."""
        created = require_utc(created_at_utc or datetime.now(), "created_at_utc")
        config = self._config

        def fail(reason: ReasonCode, error_class: str) -> NativeGuardResult:
            return self._error(scope, call_id, created, args, reason, error_class)

        if not call_id.strip():
            return fail(ReasonCode.ARGS_INVALID, "INVALID_CALL_ID")
        if not scope.native_retrieval:
            return fail(ReasonCode.NATIVE_GUARD_FAILED, "NATIVE_DISABLED")
        if (
            args.service_id_present
            and args.service_id is not None
            and args.service_id not in scope.service_scope
        ):
            return fail(ReasonCode.SCOPE_DENIED, "SERVICE_OUT_OF_SCOPE")
        if not self._engine_pin_matches(scope):
            return fail(ReasonCode.SCOPE_DENIED, "ENGINE_CONFIG_MISMATCH")

        readiness = check_readiness(policy, observation)
        if not readiness.can_query:
            return self._readiness_stop(scope, call_id, created, args, readiness)
        if policy.snapshot_sha256 != scope.retrieval_snapshot_sha256:
            return fail(ReasonCode.SNAPSHOT_DRIFT, "SNAPSHOT_PIN_MISMATCH")
        if policy.unit_config_sha256 != scope.unit_config_sha256:
            return fail(ReasonCode.SCOPE_DENIED, "UNIT_CONFIG_MISMATCH")

        request = NativeQueryRequest(
            query_text=args.query_text,
            k=args.k,
            index_fqn=policy.index_fqn,
            server_filters=self._server_filters(args, policy),
        )
        try:
            candidates = tuple(candidate_source.query(request))
        except Exception as error:  # noqa: BLE001 - a query may fail in many ways
            del error  # exception text can quote headers or values; keep class only
            return fail(ReasonCode.ENGINE_FAILURE, "NATIVE_QUERY_FAILED")

        try:
            eligible = self._eligible_units(scope, args, retrieval_source)
        except SnapshotError:
            return fail(ReasonCode.ENGINE_FAILURE, "SNAPSHOT_GUARD_FAILED")
        except Exception as error:  # noqa: BLE001 - source I/O may be any error
            del error
            return fail(ReasonCode.READ_FAILED, "SOURCE_ERROR")

        accepted: list[RetrievalHit] = []
        rejected = {reason.value: 0 for reason in NativeRejection}
        for candidate in candidates:
            if len(accepted) >= args.k:
                rejected[NativeRejection.BEYOND_TOP_K] += 1
                continue
            reason = self._candidate_rejection(candidate, eligible, scope, args)
            if reason is not None:
                rejected[reason.value] += 1
                continue
            trusted = eligible.by_id[candidate.unit_id]
            accepted.append(
                self._hit(trusted, rank=len(accepted) + 1, score=candidate.score)
            )

        counts = RetrievalCounts(
            k=args.k,
            candidates_before_as_of=len(candidates),
            manifest_rows=eligible.manifest_rows,
            verified_documents=eligible.verified_documents,
            available_documents=eligible.available_documents,
            eligible_documents=eligible.eligible_documents,
            eligible_units=eligible.eligible_units,
            matched_units=len(accepted),
            returned=len(accepted),
            excluded=dict(eligible.excluded),
            coverage_complete=eligible.coverage_complete,
        )
        reasons: set[ReasonCode] = set()
        if eligible.conflict_ids:
            reasons.add(ReasonCode.REVISION_CONFLICT)
        if eligible.unverified or rejected[NativeRejection.HASH_MISMATCH]:
            reasons.add(ReasonCode.DOCUMENT_UNVERIFIED)
        if rejected[NativeRejection.STALE_MARKER]:
            reasons.add(ReasonCode.SNAPSHOT_DRIFT)
        short_of_k = len(accepted) < args.k and eligible.eligible_units > len(accepted)
        top_k_all_filtered = not accepted and bool(candidates) and short_of_k
        if not eligible.coverage_complete or short_of_k:
            reasons.add(ReasonCode.COVERAGE_UNPROVEN)
        if not accepted and not reasons:
            reasons.update(self._empty_reasons(eligible.excluded_reasons))

        if reasons & {
            ReasonCode.REVISION_CONFLICT,
            ReasonCode.DOCUMENT_UNVERIFIED,
            ReasonCode.SNAPSHOT_DRIFT,
            ReasonCode.COVERAGE_UNPROVEN,
        }:
            status = ToolStatus.PARTIAL
        elif accepted:
            status = ToolStatus.HIT
        else:
            status = ToolStatus.EMPTY

        query_scope = self._query_scope(scope, args)
        envelope = RetrievalEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=status,
            reason_codes=ordered_reasons(reasons),
            counts=counts,
            limits=RetrievalLimits(
                max_search_k=config.max_search_k,
                max_unit_bytes=config.max_unit_bytes,
                requested_k=args.k,
                engine_kind=NATIVE_ENGINE_KIND,
            ),
            snapshot={
                "batch_id": scope.batch_id,
                "manifest_version": scope.manifest_version,
                "snapshot_sha256": scope.retrieval_snapshot_sha256,
            },
            query={
                "query_id": query_scope.query_id,
                "text_sha256": query_scope.text_sha256,
            },
            unit_config=dict(config.chunk_config.values),
            ranking_config_sha256=RANKING_CONFIG_SHA256,
            validity_policy=scope.validity_policy,
            native_retrieval=True,
            hits=tuple(accepted),
            usage={
                "candidates_before": len(candidates),
                "candidates_rejected": len(candidates) - len(accepted),
                "native_queries": 1,
            },
        )
        return NativeGuardResult(
            envelope=envelope,
            readiness=readiness,
            candidates_before=len(candidates),
            accepted=len(accepted),
            rejected=rejected,
            top_k_all_filtered=top_k_all_filtered,
            query_calls=1,
        )

    def _engine_pin_matches(self, scope: InvestigationScope) -> bool:
        """Reuse the published engine pin formula; a drift is never repaired."""
        engine = scope.retrieval_engine
        return (
            engine.kind == "LOCAL_CHUNK"
            and engine.id == CHUNK_ENGINE_ID
            and engine.schema_name == "retrieval-engine-v1"
            and engine.config_sha256 == _engine_config_sha256(self._config.chunk_config)
            and scope.unit_config_sha256 == self._config.chunk_config.unit_config_sha256
            and scope.ranking_config_sha256 == RANKING_CONFIG_SHA256
        )

    @staticmethod
    def _query_scope(scope: InvestigationScope, args: SearchQueryArgs) -> QueryScope:
        return QueryScope(
            query_text=args.query_text,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            k=args.k,
            validity_policy=scope.validity_policy,
            filters=args.filters(),
        )

    @staticmethod
    def _server_filters(
        args: SearchQueryArgs, policy: NativeBranchPolicy
    ) -> dict[str, object]:
        """Send only equality the observed API can express; never a cutoff."""
        filters: dict[str, object] = {
            "snapshot_sha256": policy.snapshot_sha256,
            "unit_config_sha256": policy.unit_config_sha256,
        }
        if args.service_id_present and args.service_id is not None:
            filters["service_id"] = args.service_id
        if args.topic is not None:
            filters["topic"] = args.topic
        if args.document_kinds is not None and len(args.document_kinds) == 1:
            filters["document_kind"] = next(iter(args.document_kinds))
        return filters

    def _eligible_units(
        self,
        scope: InvestigationScope,
        args: SearchQueryArgs,
        retrieval_source: RetrievalSource,
    ) -> EligibleUnitSet:
        """Build eligibility from the verified snapshot, not from index rows."""
        snapshot = retrieval_source.verified_snapshot(scope)
        if (
            snapshot.selector.batch_id != scope.batch_id
            or snapshot.selector.manifest_version != scope.manifest_version
            or snapshot.snapshot_sha256 != scope.retrieval_snapshot_sha256
        ):
            raise SnapshotError("SNAPSHOT_DRIFT", "GUARD", "snapshot pin drift")
        outcome = filter_candidates(snapshot, self._query_scope(scope, args))
        eligible_keys = frozenset(outcome.eligible_keys)
        state_by_key = {
            item.document.document_key: item for item in outcome.eligibility.documents
        }
        current_versions: dict[object, set[object]] = {}
        for item in outcome.eligibility.documents:
            if item.validity_state != "CURRENT":
                continue
            values = item.document.values
            current_versions.setdefault(values["document_id"], set()).add(
                values["document_version"]
            )
        conflict_ids = frozenset(
            doc_id for doc_id, versions in current_versions.items() if len(versions) > 1
        )
        conflict_rows = sum(
            1
            for item in outcome.eligibility.documents
            if item.document.values["document_id"] in conflict_ids
        )
        safe_documents = tuple(
            document
            for document in snapshot.documents
            if document.values["document_id"] not in conflict_ids
        )
        safe_snapshot = VerifiedSnapshot(
            selector=snapshot.selector,
            status=snapshot.status,
            snapshot_sha256=snapshot.snapshot_sha256,
            documents=safe_documents,
            unverified=snapshot.unverified,
            merged_replays=snapshot.merged_replays,
        )
        index = build_chunk_index(safe_snapshot, self._config.chunk_config)

        by_id: dict[str, TrustedUnit] = {}
        eligible_unit_ids: set[str] = set()
        for document in safe_documents:
            state = state_by_key.get(document.document_key)
            if state is None:
                validity, revision = _fallback_state(document.values, scope)
            else:
                validity, revision = (
                    ValidityState(state.validity_state),
                    RevisionState(state.revision_state),
                )
            for chunk in index.by_revision.get(document.revision_key, ()):
                by_id[chunk.unit_id] = TrustedUnit(
                    document=document_fields(document),
                    unit=chunk_unit_fields(chunk, index.unit_config_sha256),
                    document_key=document.document_key,
                    validity_state=validity,
                    revision_state=revision,
                )
                if document.document_key in eligible_keys:
                    eligible_unit_ids.add(chunk.unit_id)

        source_excluded = cast(Mapping[str, int], outcome.counts["excluded"])
        excluded = {name.lower(): int(source_excluded[name]) for name in _EXCLUDED_KEYS}
        excluded["conflict"] = conflict_rows
        excluded["unverified"] = len(snapshot.unverified)
        return EligibleUnitSet(
            eligible_unit_ids=frozenset(eligible_unit_ids),
            by_id=by_id,
            eligible_keys=eligible_keys,
            conflict_ids=conflict_ids,
            eligible_documents=len(eligible_keys) - conflict_rows,
            eligible_units=len(eligible_unit_ids),
            conflict_rows=conflict_rows,
            unverified=len(snapshot.unverified),
            excluded=excluded,
            excluded_reasons=tuple(outcome.reason_codes),
            manifest_rows=len(snapshot.documents) + len(snapshot.unverified),
            verified_documents=len(snapshot.documents),
            available_documents=cast(int, outcome.counts["available_documents"]),
        )

    @staticmethod
    def _candidate_rejection(
        candidate: NativeCandidate,
        eligible: EligibleUnitSet,
        scope: InvestigationScope,
        args: SearchQueryArgs,
    ) -> NativeRejection | None:
        """Reject a candidate unless every identity field resolves to trust."""
        if (
            candidate.snapshot_sha256 != scope.retrieval_snapshot_sha256
            or candidate.unit_config_sha256 != scope.unit_config_sha256
        ):
            return NativeRejection.STALE_MARKER
        trusted = eligible.by_id.get(candidate.unit_id)
        if trusted is None:
            if any(candidate.document_id == doc_id for doc_id in eligible.conflict_ids):
                return NativeRejection.CONFLICT
            return NativeRejection.UNKNOWN_UNIT
        document = trusted.document
        checks: tuple[tuple[bool, NativeRejection], ...] = (
            (
                candidate.document_key() == trusted.document_key,
                NativeRejection.WRONG_IDENTITY,
            ),
            (
                candidate.service_id == document["service_id"],
                NativeRejection.WRONG_SERVICE,
            ),
            (
                candidate.document_kind == document["document_kind"],
                NativeRejection.WRONG_IDENTITY,
            ),
            (candidate.topic == document["topic"], NativeRejection.WRONG_IDENTITY),
            (
                candidate.source_available_at_utc
                == document["source_available_at_utc"],
                NativeRejection.STALE_MARKER,
            ),
            (
                candidate.valid_from_utc == document["valid_from_utc"],
                NativeRejection.STALE_MARKER,
            ),
            (
                candidate.valid_to_utc == document["valid_to_utc"],
                NativeRejection.STALE_MARKER,
            ),
            (
                candidate.content_sha256 == document["content_sha256"],
                NativeRejection.HASH_MISMATCH,
            ),
            (
                candidate.chunk_text_sha256 == trusted.unit["chunk_text_sha256"],
                NativeRejection.HASH_MISMATCH,
            ),
            (
                (candidate.byte_start, candidate.byte_end)
                == (trusted.unit["byte_start"], trusted.unit["byte_end"]),
                NativeRejection.WRONG_IDENTITY,
            ),
        )
        for passed, reason in checks:
            if not passed:
                return reason
        if trusted.revision_state is RevisionState.CONFLICT:
            return NativeRejection.CONFLICT
        if trusted.document_key not in eligible.eligible_keys:
            return _ineligible_reason(document, scope)
        # The trusted row, not the candidate, decides scope membership.
        if args.service_id_present and args.service_id != document["service_id"]:
            return NativeRejection.WRONG_SERVICE
        if args.topic is not None and args.topic != document["topic"]:
            return NativeRejection.FILTERED
        if (
            args.document_kinds is not None
            and document["document_kind"] not in args.document_kinds
        ):
            return NativeRejection.FILTERED
        return None

    @staticmethod
    def _hit(trusted: TrustedUnit, *, rank: int, score: int) -> RetrievalHit:
        """Build a body-free hit from trusted fields only."""
        return RetrievalHit.from_mapping(
            {
                "rank": rank,
                "score": score,
                "score_kind": "NATIVE_RANK_ONLY",
                "score_comparability": "WITHIN_RUN_ONLY",
                "document": dict(trusted.document),
                "unit": dict(trusted.unit),
                "validity_state": trusted.validity_state.value,
                "revision_state": trusted.revision_state.value,
            }
        )

    @staticmethod
    def _empty_reasons(excluded_reasons: Sequence[str]) -> tuple[ReasonCode, ...]:
        mapping = {
            "NO_ELIGIBLE_DOCUMENTS": ReasonCode.NO_ELIGIBLE_DOCUMENTS,
            "ALL_FILTERED_OUT": ReasonCode.ALL_FILTERED_OUT,
            "NO_MATCH": ReasonCode.NO_MATCH,
        }
        return tuple(mapping[code] for code in excluded_reasons if code in mapping)

    def _error(
        self,
        scope: InvestigationScope,
        call_id: str,
        created: datetime,
        args: SearchQueryArgs | None,
        reason: ReasonCode,
        error_class: str,
    ) -> NativeGuardResult:
        """A stopped branch returns no candidates, no hits and no citation."""
        config = self._config
        envelope = RetrievalEnvelope(
            call_id=call_id,
            scope_sha256=scope.scope_sha256,
            as_of_utc=format_utc(scope.diagnostic_cutoff_utc),
            created_at_utc=format_utc(created),
            status=ToolStatus.ERROR,
            reason_codes=(reason,),
            counts=RetrievalCounts(
                k=args.k if args is not None else 0,
                candidates_before_as_of=0,
                manifest_rows=0,
                verified_documents=0,
                available_documents=0,
                eligible_documents=0,
                eligible_units=0,
                matched_units=0,
                returned=0,
                excluded={name: 0 for name in _EXCLUDED_KEYS}
                | {"conflict": 0, "unverified": 0},
                coverage_complete=False,
            ),
            limits=RetrievalLimits(
                max_search_k=config.max_search_k,
                max_unit_bytes=config.max_unit_bytes,
                requested_k=args.k if args is not None else 0,
                engine_kind=NATIVE_ENGINE_KIND,
            ),
            snapshot={
                "batch_id": scope.batch_id,
                "manifest_version": scope.manifest_version,
                "snapshot_sha256": scope.retrieval_snapshot_sha256,
            },
            query={},
            unit_config=dict(config.chunk_config.values),
            ranking_config_sha256=RANKING_CONFIG_SHA256,
            validity_policy=scope.validity_policy,
            native_retrieval=True,
            error_class=error_class,
            usage={
                "candidates_before": 0,
                "candidates_rejected": 0,
                "native_queries": 0,
            },
        )
        return NativeGuardResult(
            envelope=envelope,
            readiness=ReadinessResult(
                status="NOT_QUERIED", can_query=False, stop_reason=error_class
            ),
            candidates_before=0,
            accepted=0,
            rejected={reason.value: 0 for reason in NativeRejection},
            top_k_all_filtered=False,
            query_calls=0,
        )

    def _readiness_stop(
        self,
        scope: InvestigationScope,
        call_id: str,
        created: datetime,
        args: SearchQueryArgs,
        readiness: ReadinessResult,
    ) -> NativeGuardResult:
        result = self._error(
            scope,
            call_id,
            created,
            args,
            ReasonCode.NATIVE_GUARD_FAILED,
            readiness.stop_reason or "READINESS_STOPPED",
        )
        return NativeGuardResult(
            envelope=result.envelope,
            readiness=readiness,
            candidates_before=0,
            accepted=0,
            rejected=result.rejected,
            top_k_all_filtered=False,
            query_calls=0,
        )


def _ineligible_reason(
    document: Mapping[str, object], scope: InvestigationScope
) -> NativeRejection:
    """Name the eligibility rule that removed a trusted row."""
    cutoff = scope.diagnostic_cutoff_utc
    available = parse_utc_timestamp(
        document["source_available_at_utc"], "source_available_at_utc"
    )
    if available > cutoff:
        return NativeRejection.NOT_YET_AVAILABLE
    valid_from = parse_utc_timestamp(document["valid_from_utc"], "valid_from_utc")
    if valid_from > cutoff:
        return NativeRejection.NOT_YET_VALID
    valid_to = document["valid_to_utc"]
    if valid_to is not None and parse_utc_timestamp(valid_to, "valid_to_utc") <= cutoff:
        return NativeRejection.EXPIRED
    return NativeRejection.FILTERED


def _fallback_state(
    document: Mapping[str, object], scope: InvestigationScope
) -> tuple[ValidityState, RevisionState]:
    """State for verified rows the S03 filter did not select.

    Used only to label a candidate rejection: ineligible rows never become
    accepted hits, and the precise rejection reason comes from
    ``_ineligible_reason`` rather than from this coarse label.
    """
    reason = _ineligible_reason(document, scope)
    if reason is NativeRejection.EXPIRED:
        return ValidityState.EXPIRED, RevisionState.CLEAN
    if reason in (NativeRejection.NOT_YET_AVAILABLE, NativeRejection.NOT_YET_VALID):
        return ValidityState.NOT_YET_VALID, RevisionState.CLEAN
    return ValidityState.CURRENT, RevisionState.CLEAN
