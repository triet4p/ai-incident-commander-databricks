"""Targeted checks for the opt-in native candidate guards.

Every row, body and candidate here is synthetic inline fixture data.  The
recording source is a test oracle, not a Databricks adapter: it only returns
prepared candidates and counts calls.  No network, index query, notebook,
model call or Databricks mutation is involved.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from incident_investigation import (
    ContextMode,
    FixtureRetrievalSource,
    InvestigationScope,
    NativeBranchPolicy,
    NativeCandidate,
    NativeEvidenceGuard,
    NativeGuardResult,
    NativeQueryRequest,
    NativeReadinessObservation,
    NativeRejection,
    ReasonCode,
    SearchQueryArgs,
    ToolStatus,
    build_context_payloads,
    compare_context_payloads,
)
from incident_investigation.native_policy import REQUIRED_MARKERS
from incident_investigation.retrieval_tool import (
    SearchReadConfig,
    _engine_config_sha256,
)
from synthetic_incidents.retrieval_baseline import (
    RANKING_CONFIG_SHA256,
    document_fields,
)
from synthetic_incidents.retrieval_chunking import (
    ChunkIndex,
    build_chunk_index,
    chunk_unit_fields,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)

BATCH = "batch-native-demo"
MANIFEST = "retrieval-native-v1"
CUTOFF = "2030-04-15T14:20:00Z"
CREATED = datetime(2030, 4, 15, 15, 0, tzinfo=UTC)
RUNBOOK = b"""# Checkout API latency runbook

## Confirm scope
Compare checkout latency with the payments-db dependency.

## First checks
Read the alert transition time and the first latency sample.
"""
OLD_POSTMORTEM = b"""# Checkout latency postmortem (old)

The old revision is outside the diagnostic validity window.
"""
BOUNDARY_IN = b"""# Boundary runbook published at cutoff

This revision becomes available and valid exactly at the cutoff.
"""
BOUNDARY_OUT = b"""# Boundary postmortem ending at cutoff

This revision is already expired at the cutoff.
"""
FUTURE = b"""# Future revision

This revision is not available at the cutoff.
"""
CONFLICT_A = b"""# Conflicting revision A

Two current revisions must both be isolated.
"""
CONFLICT_B = b"""# Conflicting revision B

Two current revisions must both be isolated.
"""


def _row(
    *,
    document_id: str,
    version: int,
    body: bytes,
    available: str = "2030-03-17T00:00:00Z",
    valid_from: str = "2030-03-01T00:00:00Z",
    valid_to: str | None = None,
    kind: str = "RUNBOOK",
    service_id: str | None = "checkout-api",
    source_version: int = 1,
) -> dict[str, object]:
    digest = hashlib.sha256(body).hexdigest()
    filename = f"{document_id}-v{version}-s{source_version}-{digest}.md"
    return {
        "document_id": document_id,
        "document_version": version,
        "manifest_version": MANIFEST,
        "source_version": source_version,
        "document_kind": kind,
        "service_id": service_id,
        "topic": "checkout",
        "valid_from_utc": valid_from,
        "valid_to_utc": valid_to,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": f"rec_{document_id}_{version}",
        "source_batch_id": BATCH,
        "payload_sha256": hashlib.sha256(b"synthetic source payload").hexdigest(),
        "source_available_at_utc": available,
        "contract_version": "incident-contract-v1",
        "generator_version": "synthetic-generator-v1",
        "seed": 42,
        "ingested_at_utc": "2030-04-15T13:55:00Z",
        "uri": f"/Volumes/ai_incident_commander/bronze_layer/incident_corpus/{filename}",
    }


@dataclass(frozen=True)
class World:
    """Verified snapshot plus the manifest-derived candidate builder."""

    scope: InvestigationScope
    source: FixtureRetrievalSource
    snapshot: VerifiedSnapshot
    index: ChunkIndex

    def candidate(
        self,
        doc_id: str,
        *,
        rank: int = 1,
        version: int | None = None,
        snippet: str | None = None,
        **changes: Any,  # pydantic validates each field value in this test oracle
    ) -> NativeCandidate:
        document = next(
            item
            for item in self.snapshot.documents
            if item.values["document_id"] == doc_id
            and (version is None or item.values["document_version"] == version)
        )
        chunks = self.index.by_revision[document.revision_key]
        chunk = chunks[0]
        fields = document_fields(document)
        unit = chunk_unit_fields(chunk, self.index.unit_config_sha256)
        values: dict[str, object] = {
            "rank": rank,
            "score": 0,
            "unit_id": str(unit["unit_id"]),
            "document_id": str(fields["document_id"]),
            "document_version": cast(int, fields["document_version"]),
            "manifest_version": str(fields["manifest_version"]),
            "source_version": cast(int, fields["source_version"]),
            "content_sha256": str(fields["content_sha256"]),
            "chunk_text_sha256": str(unit["chunk_text_sha256"]),
            "byte_start": cast(int, unit["byte_start"]),
            "byte_end": cast(int, unit["byte_end"]),
            "source_available_at_utc": str(fields["source_available_at_utc"]),
            "valid_from_utc": str(fields["valid_from_utc"]),
            "valid_to_utc": fields["valid_to_utc"],
            "service_id": fields["service_id"],
            "document_kind": str(fields["document_kind"]),
            "topic": fields["topic"],
            "snapshot_sha256": self.scope.retrieval_snapshot_sha256,
            "unit_config_sha256": self.scope.unit_config_sha256,
            "snippet": snippet,
        }
        values.update(changes)
        return NativeCandidate.model_validate(values)


class RecordingSource:
    """Test-only candidate source: counts calls, performs no I/O."""

    def __init__(self, candidates: Sequence[NativeCandidate]) -> None:
        self._candidates = tuple(candidates)
        self.requests: list[NativeQueryRequest] = []

    def query(self, request: NativeQueryRequest) -> Sequence[NativeCandidate]:
        self.requests.append(request)
        return self._candidates


def _world(extra_rows: Sequence[tuple[dict[str, object], bytes]] = ()) -> World:
    pairs: list[tuple[dict[str, object], bytes]] = [
        (
            _row(
                document_id="doc-checkout-runbook",
                version=3,
                body=RUNBOOK,
                available="2030-04-01T00:00:00Z",
            ),
            RUNBOOK,
        ),
        (
            _row(
                document_id="doc-checkout-postmortem",
                version=1,
                body=OLD_POSTMORTEM,
                kind="POSTMORTEM",
                valid_to="2030-03-15T00:00:00Z",
            ),
            OLD_POSTMORTEM,
        ),
    ]
    pairs.extend(extra_rows)
    rows = [row for row, _ in pairs]
    files = {str(row["uri"]): body for row, body in pairs}
    snapshot = read_snapshot(SnapshotSelector(BATCH, MANIFEST), rows, files.__getitem__)
    config = SearchReadConfig().chunk_config
    scope = InvestigationScope.from_mapping(
        {
            "scope_policy_version": "investigation-scope-v1",
            "investigation_id": "inv-native-01",
            "incident_id": "inc-native-01",
            "environment_id": "prod-eu1",
            "affected_service_id": "checkout-api",
            "service_scope": ["checkout-api", "payments-db"],
            "window_start_utc": "2030-04-15T14:00:00Z",
            "window_end_utc": "2030-04-15T14:30:00Z",
            "diagnostic_cutoff_utc": CUTOFF,
            "batch_id": BATCH,
            "manifest_version": MANIFEST,
            "retrieval_snapshot_sha256": snapshot.snapshot_sha256,
            "retrieval_engine": {
                "schema": "retrieval-engine-v1",
                "kind": "LOCAL_CHUNK",
                "id": "local-lexical-chunk-v1",
                "config_sha256": _engine_config_sha256(config),
            },
            "unit_config_sha256": config.unit_config_sha256,
            "ranking_config_sha256": RANKING_CONFIG_SHA256,
            "validity_policy": "CURRENT_AT_AS_OF",
            "native_retrieval": True,
        }
    )
    source = FixtureRetrievalSource(rows, files)
    return World(
        scope=scope,
        source=source,
        snapshot=source.verified_snapshot(scope),
        index=build_chunk_index(source.verified_snapshot(scope), config),
    )


def _policy(world: World, *, enabled: bool = True) -> NativeBranchPolicy:
    return NativeBranchPolicy(
        enabled=enabled,
        index_fqn="ai_incident_commander.gold_layer.retrieval_chunks_native_v1_index",
        source_table="ai_incident_commander.gold_layer.retrieval_chunks_native_v1",
        source_table_version=1,
        snapshot_sha256=world.scope.retrieval_snapshot_sha256,
        unit_config_sha256=world.scope.unit_config_sha256,
        row_count=len(world.snapshot.documents),
        principal="fixture-notebook-principal",
        query_permission="CAN_QUERY",
        marker_sources={name: f"fixture:{name}" for name in REQUIRED_MARKERS},
        authorization_ref="fixture-owner-approval",
    )


def _observation(world: World) -> NativeReadinessObservation:
    policy = _policy(world)
    return NativeReadinessObservation(
        index_fqn=policy.index_fqn,
        state="ONLINE_NO_PENDING_UPDATE",
        ready=True,
        source_table=policy.source_table,
        source_table_version=policy.source_table_version,
        indexed_row_count=policy.row_count,
        snapshot_sha256=policy.snapshot_sha256,
        unit_config_sha256=policy.unit_config_sha256,
        synced_at_utc="2030-04-15T14:10:00Z",
        principal=policy.principal,
        query_permission=policy.query_permission,
        marker_sources=dict(policy.marker_sources),
    )


def _run(
    world: World,
    candidates: Sequence[NativeCandidate],
    *,
    k: int = 3,
    scope: InvestigationScope | None = None,
    policy: NativeBranchPolicy | None = None,
    observation: NativeReadinessObservation | None = None,
    query_text: str = "checkout latency",
) -> tuple[NativeGuardResult, RecordingSource]:
    native_source = RecordingSource(candidates)
    result = NativeEvidenceGuard().guard(
        scope=scope or world.scope,
        args=SearchQueryArgs(query_text=query_text, k=k),
        policy=policy or _policy(world),
        observation=observation or _observation(world),
        candidate_source=native_source,
        retrieval_source=world.source,
        call_id="call-native-01",
        created_at_utc=CREATED,
    )
    return result, native_source


def _runbook(world: World, rank: int = 1, **changes: Any) -> NativeCandidate:
    return world.candidate("doc-checkout-runbook", rank=rank, **changes)


def _expired(world: World, rank: int = 1, **changes: Any) -> NativeCandidate:
    return world.candidate("doc-checkout-postmortem", version=1, rank=rank, **changes)


def test_native_branch_is_disabled_by_default_without_any_query() -> None:
    """Both switches must be on; neither default can touch the source."""
    world = _world()
    raw = _runbook(world)
    disabled_policy = _policy(world, enabled=False)
    off_scope = world.scope.model_copy(update={"native_retrieval": False})

    both_off, source_a = _run(world, [raw], scope=off_scope, policy=disabled_policy)
    scope_only, source_b = _run(world, [raw], scope=world.scope, policy=disabled_policy)
    policy_only, source_c = _run(world, [raw], scope=off_scope)

    for result, source in (
        (both_off, source_a),
        (scope_only, source_b),
        (policy_only, source_c),
    ):
        assert result.envelope.status is ToolStatus.ERROR
        assert result.envelope.reason_codes == (ReasonCode.NATIVE_GUARD_FAILED,)
        assert result.envelope.error_class == "NATIVE_DISABLED"
        assert result.query_calls == 0
        assert source.requests == []
        assert result.envelope.hits == ()
    assert NativeBranchPolicy().enabled is False
    assert (
        InvestigationScope.from_mapping(
            {**world.scope.mapping(), "native_retrieval": False}
        ).native_retrieval
        is False
    )


def test_expired_high_rank_candidate_is_rejected_before_any_payload() -> None:
    """A top-ranked expired revision cannot enter hits or either context."""
    world = _world()
    expired = _expired(world, rank=1, snippet="SENTINEL_EXPIRED_RAW")
    valid = _runbook(world, rank=2)
    result, source = _run(world, [expired, valid], k=1)

    assert result.envelope.status is ToolStatus.HIT
    assert [hit.evidence_key for hit in result.envelope.hits] == [valid.unit_id]
    assert result.rejected[NativeRejection.EXPIRED] == 1
    assert source.requests and source.requests[0].k == 1
    assert "snapshot_sha256" in source.requests[0].server_filters
    assert "as_of_utc" not in source.requests[0].server_filters
    comparison = compare_context_payloads([expired, valid], result)
    assert expired.unit_id in comparison.raw_candidate_ids
    assert expired.unit_id in comparison.rejected_ids
    assert comparison.safe is True
    for mode, payload in build_context_payloads(result).items():
        rendered = str(payload.mapping())
        assert expired.unit_id not in rendered
        assert "SENTINEL_EXPIRED_RAW" not in rendered
        if mode is ContextMode.PRELOADED:
            assert valid.unit_id in rendered
        else:
            assert valid.unit_id not in rendered
            assert payload.pointers == ()
    assert "SENTINEL_EXPIRED_RAW" not in str(result.mapping())


def test_future_and_exact_boundary_candidates_follow_the_cutoff() -> None:
    """Availability at cutoff is in; validity ending at cutoff is out."""
    boundary_row = _row(
        document_id="doc-boundary-in",
        version=1,
        body=BOUNDARY_IN,
        available=CUTOFF,
        valid_from=CUTOFF,
    )
    ending_row = _row(
        document_id="doc-boundary-out",
        version=1,
        body=BOUNDARY_OUT,
        kind="POSTMORTEM",
        available=CUTOFF,
        valid_to=CUTOFF,
    )
    future_row = _row(
        document_id="doc-future",
        version=1,
        body=FUTURE,
        available="2030-04-15T14:20:01Z",
    )
    world = _world(
        [(boundary_row, BOUNDARY_IN), (ending_row, BOUNDARY_OUT), (future_row, FUTURE)]
    )
    candidates = [
        world.candidate("doc-future", rank=1),
        world.candidate("doc-boundary-out", rank=2),
        world.candidate("doc-boundary-in", rank=3),
    ]
    result, _ = _run(world, candidates, k=1)

    assert result.rejected[NativeRejection.NOT_YET_AVAILABLE] == 1
    assert result.rejected[NativeRejection.EXPIRED] == 1
    accepted = {hit.evidence_key for hit in result.envelope.hits}
    assert accepted == {world.candidate("doc-boundary-in").unit_id}
    assert result.envelope.status is ToolStatus.HIT
    assert result.envelope.counts.excluded["expired"] >= 1


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"service_id": "payments-db"}, NativeRejection.WRONG_SERVICE),
        ({"unit_id": "chk1_wrong_unit"}, NativeRejection.UNKNOWN_UNIT),
        ({"document_id": "doc-another"}, NativeRejection.WRONG_IDENTITY),
        ({"content_sha256": "0" * 64}, NativeRejection.HASH_MISMATCH),
        ({"chunk_text_sha256": "1" * 64}, NativeRejection.HASH_MISMATCH),
        ({"byte_end": 99999}, NativeRejection.WRONG_IDENTITY),
        ({"snapshot_sha256": "2" * 64}, NativeRejection.STALE_MARKER),
        ({"unit_config_sha256": "3" * 64}, NativeRejection.STALE_MARKER),
        (
            {"source_available_at_utc": "2030-01-01T00:00:00Z"},
            NativeRejection.STALE_MARKER,
        ),
    ],
)
def test_wrong_scope_identity_and_hash_candidates_are_rejected(
    changes: Mapping[str, str | int | None], reason: NativeRejection
) -> None:
    """Index metadata never outranks the verified manifest and bytes."""
    world = _world()
    tampered = _runbook(world, rank=1, **changes)
    valid = _runbook(world, rank=2)
    result, _ = _run(world, [tampered, valid], k=1)

    assert result.rejected[reason] >= 1
    assert [hit.evidence_key for hit in result.envelope.hits] == [valid.unit_id]
    expected_status = (
        ToolStatus.PARTIAL
        if reason in {NativeRejection.HASH_MISMATCH, NativeRejection.STALE_MARKER}
        else ToolStatus.HIT
    )
    assert result.envelope.status is expected_status


def test_revision_conflict_from_native_candidates_is_isolated() -> None:
    """Two current versions never contribute a hit, even with a valid peer."""
    row_a = _row(
        document_id="doc-conflict",
        version=1,
        body=CONFLICT_A,
        valid_from="2030-03-01T00:00:00Z",
    )
    row_b = _row(
        document_id="doc-conflict",
        version=2,
        body=CONFLICT_B,
        valid_from="2030-03-01T00:00:00Z",
    )
    world = _world([(row_a, CONFLICT_A), (row_b, CONFLICT_B)])
    candidates = [
        world.candidate("doc-conflict", version=1, rank=1),
        world.candidate("doc-conflict", version=2, rank=2),
        _runbook(world, rank=3),
    ]
    result, _ = _run(world, candidates, k=3)

    assert result.envelope.status is ToolStatus.PARTIAL
    assert ReasonCode.REVISION_CONFLICT in result.envelope.reason_codes
    assert result.rejected[NativeRejection.CONFLICT] >= 1
    assert {hit.evidence_key for hit in result.envelope.hits} == {
        _runbook(world).unit_id
    }
    assert all("doc-conflict" not in str(hit.mapping()) for hit in result.envelope.hits)


@pytest.mark.parametrize(
    ("changes", "stop_reason"),
    [
        ({"ready": False, "state": "ONLINE"}, "INDEX_NOT_READY"),
        ({"state": "ONLINE_NO_PENDING_UPDATE", "ready": False}, "INDEX_NOT_READY"),
        ({"source_table_version": None}, "SYNC_MARKER_MISSING"),
        ({"source_table_version": 0}, "INDEX_STALE"),
        ({"snapshot_sha256": "4" * 64}, "INDEX_STALE"),
        ({"unit_config_sha256": "5" * 64}, "INDEX_STALE"),
        ({"indexed_row_count": 0}, "INDEX_STALE"),
        ({"principal": "another-principal"}, "SCOPE_DENIED"),
        ({"query_permission": "MANAGE"}, "SCOPE_DENIED"),
    ],
)
def test_readiness_marker_or_identity_failures_stop_before_query(
    changes: Mapping[str, str | int | None], stop_reason: str
) -> None:
    """Missing/stale markers and identity mismatches never query best effort."""
    world = _world()
    observation = replace(_observation(world), **changes)
    result, source = _run(world, [_runbook(world)], observation=observation)

    assert result.envelope.status is ToolStatus.ERROR
    assert result.envelope.reason_codes == (ReasonCode.NATIVE_GUARD_FAILED,)
    assert result.envelope.error_class == stop_reason
    assert result.readiness.stop_reason == stop_reason
    assert result.query_calls == 0
    assert source.requests == []
    assert result.envelope.hits == ()


def test_missing_marker_provenance_stops_before_query() -> None:
    """A version value without a declared source is not a usable marker."""
    world = _world()
    observation = _observation(world)
    markers = dict(observation.marker_sources)
    del markers["source_table_version"]
    result, source = _run(
        world,
        [_runbook(world)],
        observation=replace(observation, marker_sources=markers),
    )
    assert result.envelope.error_class == "SYNC_MARKER_MISSING"
    assert result.query_calls == 0
    assert source.requests == []


def test_all_top_k_candidates_filtered_is_partial_not_authoritative_empty() -> None:
    """Filtering after top-k leaves a coverage gap, not an authoritative miss."""
    world = _world()
    expired = _expired(world, rank=1, snippet="SENTINEL_ONLY_EXPIRED")
    result, source = _run(world, [expired], k=3)

    assert result.envelope.status is ToolStatus.PARTIAL
    assert ReasonCode.COVERAGE_UNPROVEN in result.envelope.reason_codes
    assert ReasonCode.NO_MATCH not in result.envelope.reason_codes
    assert result.top_k_all_filtered is True
    assert result.envelope.hits == ()
    assert result.envelope.counts.eligible_units > 0
    assert result.rejected[NativeRejection.EXPIRED] == 1
    assert source.requests and result.query_calls == 1


def test_fewer_than_k_valid_hits_keep_the_recall_gap() -> None:
    """No lower-ranked eligible unit is silently backfilled to reach k."""
    world = _world()
    result, _ = _run(world, [_runbook(world)], k=3)
    assert len(result.envelope.hits) == 1
    assert result.envelope.status is ToolStatus.PARTIAL
    assert ReasonCode.COVERAGE_UNPROVEN in result.envelope.reason_codes
    assert result.envelope.counts.returned < result.envelope.counts.k
    assert any(key.startswith("expired") for key in result.envelope.counts.excluded)


def test_authoritative_empty_is_separate_from_filtered_top_k() -> None:
    """A fully filtered scope is EMPTY with its own reason, not PARTIAL."""
    world = _world()
    candidate = _runbook(world)
    result, _ = _run(world, [candidate], k=1, query_text="checkout latency")
    args = SearchQueryArgs(
        query_text="checkout latency",
        service_id="payments-db",
        service_id_present=True,
        k=1,
    )
    filtered = NativeEvidenceGuard().guard(
        scope=world.scope,
        args=args,
        policy=_policy(world),
        observation=_observation(world),
        candidate_source=RecordingSource([candidate]),
        retrieval_source=world.source,
        call_id="call-native-filtered",
        created_at_utc=CREATED,
    )

    assert result.envelope.status is ToolStatus.HIT
    assert filtered.envelope.status is ToolStatus.EMPTY
    assert filtered.envelope.reason_codes == (ReasonCode.ALL_FILTERED_OUT,)
    assert filtered.envelope.hits == ()
    assert filtered.envelope.counts.eligible_units == 0
    assert ReasonCode.COVERAGE_UNPROVEN not in filtered.envelope.reason_codes


def test_hit_provenance_comes_from_verified_snapshot_not_candidate() -> None:
    """Even a candidate with plausible metadata cannot redefine a span."""
    world = _world()
    candidate = _runbook(
        world,
        source_available_at_utc="2030-01-01T00:00:00Z",
        valid_from_utc="2030-01-01T00:00:00Z",
        snippet="SENTINEL_SHOULD_NOT_APPEAR",
    )
    result, _ = _run(world, [candidate], k=1)

    assert result.rejected[NativeRejection.STALE_MARKER] == 1
    assert result.envelope.hits == ()
    assert "SENTINEL_SHOULD_NOT_APPEAR" not in str(result.envelope.to_mapping())
    trusted = next(
        item
        for item in world.snapshot.documents
        if item.values["document_id"] == "doc-checkout-runbook"
    )
    assert trusted.values["source_available_at_utc"] == "2030-04-01T00:00:00Z"


def test_scope_engine_pin_mismatch_stops_before_query() -> None:
    """The native guard reuses the same snapshot/chunk pin as the baseline."""
    world = _world()
    bad_scope = world.scope.model_copy(update={"unit_config_sha256": "6" * 64})
    result, source = _run(world, [_runbook(world)], scope=bad_scope)
    assert result.envelope.status is ToolStatus.ERROR
    assert result.envelope.reason_codes == (ReasonCode.SCOPE_DENIED,)
    assert result.query_calls == 0
    assert source.requests == []
