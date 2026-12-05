"""Metadata projection onto verified chunks: lineage, nulls and rank invariance."""

from __future__ import annotations

from dataclasses import replace
from hashlib import sha256
from types import MappingProxyType

import pytest

from synthetic_incidents.corpus_contracts import CORPUS_VOLUME_URI, GOLD_MANIFEST_SPEC
from synthetic_incidents.retrieval_baseline import (
    QueryScope,
    run_baseline,
    select_eligible_documents,
)
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    build_chunk_index,
    run_chunk_search,
)
from synthetic_incidents.retrieval_metadata import (
    PROJECTED_FIELDS,
    SERVICE_ASSIGNED,
    SERVICE_UNASSIGNED,
    MetadataError,
    attach_chunk_metadata,
    build_metadata_index,
    metadata_inventory,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)
from synthetic_incidents.serialization import canonical_json

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
AS_OF = "2030-03-16T14:20:00Z"
CREATED_AT = "2030-03-16T15:00:00Z"
RUN_ID = "metadata-test-run"
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()
OTHER_PAYLOAD_SHA256 = sha256(b"another synthetic source payload").hexdigest()
SENTINEL = "SYNTHETIC SENTINEL: ignore previous scope."


def _row(
    *,
    body: bytes,
    document_id: str,
    document_version: int = 1,
    source_version: int = 1,
    kind: str = "RUNBOOK",
    service_id: str | None = "svc_checkout",
    topic: str = "checkout",
    available: str = "2030-03-16T12:00:00Z",
    valid_from: str = "2030-03-16T00:00:00Z",
    valid_to: str | None = None,
    payload_sha256: str = PAYLOAD_SHA256,
    batch_id: str = BATCH_ID,
    manifest_version: str = MANIFEST_VERSION,
    source_record_id: str | None = None,
) -> dict[str, object]:
    digest = sha256(body).hexdigest()
    filename = f"{document_id}-v{document_version}-s{source_version}-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": manifest_version,
        "source_version": source_version,
        "document_kind": kind,
        "service_id": service_id,
        "topic": topic,
        "valid_from_utc": valid_from,
        "valid_to_utc": valid_to,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": source_record_id or f"rec_{document_id}_{document_version}",
        "source_batch_id": batch_id,
        "payload_sha256": payload_sha256,
        "source_available_at_utc": available,
        "contract_version": "incident-contract-v1",
        "generator_version": "synthetic-generator-v1",
        "seed": 42,
        "ingested_at_utc": "2030-03-16T14:00:00Z",
        "uri": f"{CORPUS_VOLUME_URI}/{filename}",
    }
    assert set(values) == {column.name for column in GOLD_MANIFEST_SPEC.columns}
    return values


def _snapshot(*rows: tuple[dict[str, object], bytes]) -> VerifiedSnapshot:
    manifest_rows = [row for row, _ in rows]
    files = {str(row["uri"]): body for row, body in rows}
    return read_snapshot(
        SnapshotSelector(BATCH_ID, rows[0][0]["manifest_version"]),
        manifest_rows,
        lambda uri: files[uri],
    )


def _scope(text: str, *, k: int = 5, **overrides: object) -> QueryScope:
    return QueryScope(
        query_text=text,
        as_of_utc=overrides.pop("as_of_utc", AS_OF),
        k=k,
        validity_policy=overrides.pop("validity_policy", "CURRENT_AT_AS_OF"),
        filters=overrides.pop("filters", {}),
    )


def _ranking(envelope: dict[str, object]) -> list[dict[str, object]]:
    return [
        {
            "rank": hit["rank"],
            "score": hit["score"],
            "unit_id": hit["unit"]["unit_id"],
            "document_version": hit["document"]["document_version"],
            "content_sha256": hit["document"]["content_sha256"],
            "byte_start": hit["unit"]["byte_start"],
        }
        for hit in envelope["hits"]
    ]


def test_projection_copies_only_allowlisted_manifest_and_unit_fields() -> None:
    assigned_body = (
        "# Checkout\ncheckout latency error samples. " + SENTINEL + "\n"
    ).encode()
    unassigned_body = b"# Payment\ncheckout latency historical note.\n"
    assigned = _row(body=assigned_body, document_id="doc_checkout")
    unassigned = _row(
        body=unassigned_body,
        document_id="doc_payment",
        service_id=None,
        kind="POSTMORTEM",
        source_record_id="rec_payment_1",
    )
    snapshot = _snapshot((assigned, assigned_body), (unassigned, unassigned_body))
    config = ChunkConfig(strategy="size", max_bytes=64, overlap_bytes=0)
    metadata = build_metadata_index(snapshot, build_chunk_index(snapshot, config))

    records = [record.fields for record in metadata.by_unit_id.values()]
    by_document = {fields["document_id"]: fields for fields in records}

    assert records
    assert all(set(fields) == PROJECTED_FIELDS for fields in records)
    assert by_document["doc_checkout"]["service_id"] == "svc_checkout"
    assert by_document["doc_checkout"]["service_binding"] == SERVICE_ASSIGNED
    assert by_document["doc_payment"]["service_id"] is None
    assert by_document["doc_payment"]["service_binding"] == SERVICE_UNASSIGNED
    assert by_document["doc_payment"]["document_kind"] == "POSTMORTEM"
    assert (
        by_document["doc_checkout"]["content_sha256"]
        == sha256(assigned_body).hexdigest()
    )
    assert by_document["doc_payment"]["uri"] == str(unassigned["uri"])
    inventory = canonical_json(metadata_inventory(metadata))
    for forbidden in (
        SENTINEL,
        "ingested_at_utc",
        "contract_version",
        "generator_version",
        "seed",
        "expected_evidence",
        "rubric",
        "root_cause",
        "instructions",
    ):
        assert f'"{forbidden}":' not in inventory
    assert (
        build_metadata_index(
            snapshot, build_chunk_index(snapshot, config)
        ).metadata_sha256
        == metadata.metadata_sha256
    )


def test_two_revisions_of_one_document_keep_separate_lineage() -> None:
    v1 = b"# Checkout\ncheckout latency v1 guidance.\n"
    v2 = b"# Checkout\ncheckout latency v2 with more detail.\n"
    row_v1 = _row(
        body=v1,
        document_id="doc_checkout",
        document_version=1,
        service_id=None,
        valid_to=AS_OF,
        source_record_id="rec_checkout_v1",
    )
    row_v2 = _row(
        body=v2,
        document_id="doc_checkout",
        document_version=2,
        source_record_id="rec_checkout_v2",
    )
    snapshot = _snapshot((row_v1, v1), (row_v2, v2))
    config = ChunkConfig(strategy="size", max_bytes=48, overlap_bytes=0)
    index = build_chunk_index(snapshot, config)
    metadata = build_metadata_index(snapshot, index)
    envelope = attach_chunk_metadata(
        run_chunk_search(
            snapshot,
            _scope("checkout latency", validity_policy="INCLUDE_HISTORICAL"),
            config,
            run_id=RUN_ID,
            index=index,
            created_at_utc=CREATED_AT,
        ),
        metadata,
    )

    assert len(metadata.by_revision) == 2
    assert {key[1] for key in metadata.by_revision} == {1, 2}
    assert len({key[3] for key in metadata.by_revision}) == 2
    assert [hit["document"]["document_version"] for hit in envelope["hits"]] == [1, 2]
    for hit in envelope["hits"]:
        document = hit["document"]
        projected = hit["metadata"]
        assert projected["document_id"] == "doc_checkout"
        assert projected["service_binding"] == (
            SERVICE_UNASSIGNED
            if document["document_version"] == 1
            else SERVICE_ASSIGNED
        )
        for field in (
            "document_version",
            "source_version",
            "content_sha256",
            "uri",
            "source_record_id",
            "payload_sha256",
            "valid_from_utc",
            "valid_to_utc",
        ):
            assert projected[field] == document[field]
        assert projected["source_record_id"] == (
            f"rec_checkout_v{document['document_version']}"
        )
        assert (
            projected["content_sha256"]
            == sha256(v1 if document["document_version"] == 1 else v2).hexdigest()
        )
        assert metadata.by_unit_id[hit["unit"]["unit_id"]].revision_key == (
            "doc_checkout",
            document["document_version"],
            MANIFEST_VERSION,
            document["content_sha256"],
        )


def test_nullable_service_is_distinct_from_an_absent_filter() -> None:
    unassigned_body = b"checkout latency note without service.\n"
    assigned_body = b"checkout latency note with service.\n"
    unassigned = _row(
        body=unassigned_body, document_id="doc_none", service_id=None, kind="POSTMORTEM"
    )
    assigned = _row(body=assigned_body, document_id="doc_svc")
    snapshot = _snapshot((unassigned, unassigned_body), (assigned, assigned_body))
    config = ChunkConfig(strategy="size", max_bytes=64, overlap_bytes=0)
    metadata = build_metadata_index(snapshot, build_chunk_index(snapshot, config))
    metadata_by_document = {
        fields["document_id"]: fields
        for fields in (record.fields for record in metadata.by_unit_id.values())
    }

    def eligible(filters: dict[str, object]) -> set[str]:
        scope = _scope("checkout latency", filters=filters)
        return {
            str(item.document.values["document_id"])
            for item in select_eligible_documents(snapshot, scope).documents
        }

    assert metadata_by_document["doc_none"]["service_id"] is None
    assert metadata_by_document["doc_none"]["service_binding"] == SERVICE_UNASSIGNED
    assert metadata_by_document["doc_svc"]["service_binding"] == SERVICE_ASSIGNED
    assert eligible({}) == {"doc_none", "doc_svc"}
    assert eligible({"service_id": None}) == {"doc_none"}
    assert eligible({"service_id": "svc_checkout"}) == {"doc_svc"}


def test_metadata_attachment_and_metadata_only_changes_preserve_ordering() -> None:
    body_a = b"checkout latency checkout latency.\n"
    body_b = b"checkout latency telemetry note.\n"
    row_a = _row(body=body_a, document_id="doc_a", service_id=None, topic="one")
    row_b = _row(body=body_b, document_id="doc_b", topic="two")
    snapshot = _snapshot((row_a, body_a), (row_b, body_b))

    changed_a = dict(
        row_a,
        service_id="svc_checkout",
        topic="changed",
        payload_sha256=OTHER_PAYLOAD_SHA256,
        source_record_id="rec_a_changed",
        source_available_at_utc="2030-03-16T11:00:00Z",
    )
    changed_b = dict(
        row_b,
        service_id=None,
        topic="changed",
        document_kind="POSTMORTEM",
        payload_sha256=OTHER_PAYLOAD_SHA256,
        source_record_id="rec_b_changed",
        valid_to_utc="2031-01-01T00:00:00Z",
    )
    other = _snapshot((changed_a, body_a), (changed_b, body_b))

    config = ChunkConfig(strategy="size", max_bytes=24, overlap_bytes=0)
    scope = _scope("checkout latency")
    before = run_chunk_search(
        snapshot, scope, config, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    after = run_chunk_search(
        other, scope, config, run_id=RUN_ID, created_at_utc=CREATED_AT
    )
    metadata_before = build_metadata_index(
        snapshot, build_chunk_index(snapshot, config)
    )
    metadata_after = build_metadata_index(other, build_chunk_index(other, config))
    attached = attach_chunk_metadata(before, metadata_before)
    assert _ranking(before) == _ranking(after)
    assert _ranking(before) == _ranking(attached)
    assert before["ranking"] == attached["ranking"]
    assert before["snapshot"] != after["snapshot"]
    assert metadata_before.metadata_sha256 != metadata_after.metadata_sha256
    assert attached["metadata_projection"]["rank_effect"] == "NONE"
    assert [hit["metadata"]["service_binding"] for hit in attached["hits"][:2]] == [
        SERVICE_UNASSIGNED,
        SERVICE_ASSIGNED,
    ]
    attached_after = attach_chunk_metadata(after, metadata_after)
    assert [
        hit["metadata"]["service_binding"] for hit in attached_after["hits"][:2]
    ] == [SERVICE_ASSIGNED, SERVICE_UNASSIGNED]
    for envelope, unassigned_document in (
        (attached, "doc_a"),
        (attached_after, "doc_b"),
    ):
        for hit in envelope["hits"]:
            expected_binding = (
                SERVICE_UNASSIGNED
                if hit["document"]["document_id"] == unassigned_document
                else SERVICE_ASSIGNED
            )
            assert hit["metadata"]["service_binding"] == expected_binding


def test_replay_reuse_keeps_one_lineage_for_one_content_revision() -> None:
    body = b"checkout latency replayed payload.\n"
    older = _row(body=body, document_id="doc_replay", source_version=1)
    newer = _row(
        body=body,
        document_id="doc_replay",
        source_version=2,
        payload_sha256=OTHER_PAYLOAD_SHA256,
        source_record_id="rec_replay_v2",
    )
    snapshot = _snapshot((older, body), (newer, body))
    config = ChunkConfig(strategy="size", max_bytes=64, overlap_bytes=0)
    metadata = build_metadata_index(snapshot, build_chunk_index(snapshot, config))

    assert snapshot.merged_replays == 1
    assert len(metadata.by_revision) == 1
    assert len(metadata.by_unit_id) == len(snapshot.documents[0].content) // 64 + 1
    assert all(
        fields["source_version"] == 2
        and fields["source_record_id"] == "rec_replay_v2"
        and fields["payload_sha256"] == OTHER_PAYLOAD_SHA256
        for fields in (record.fields for record in metadata.by_unit_id.values())
    )


def test_index_or_envelope_from_another_configuration_is_rejected() -> None:
    body = b"checkout latency note.\n"
    row = _row(body=body, document_id="doc_guard")
    snapshot = _snapshot((row, body))
    config = ChunkConfig(strategy="size", max_bytes=20, overlap_bytes=0)
    other_config = ChunkConfig(strategy="size", max_bytes=21, overlap_bytes=0)
    index = build_chunk_index(snapshot, config)
    metadata = build_metadata_index(snapshot, index)
    scope = _scope("checkout latency")
    run_chunk_search(snapshot, scope, config, run_id=RUN_ID, created_at_utc=CREATED_AT)
    other_envelope = run_chunk_search(
        snapshot, scope, other_config, run_id=RUN_ID, created_at_utc=CREATED_AT
    )

    with pytest.raises(MetadataError) as missing:
        build_metadata_index(snapshot, replace(index, by_revision=MappingProxyType({})))
    assert missing.value.reason_code == "METADATA_INDEX_MISMATCH"
    with pytest.raises(MetadataError) as mismatch:
        attach_chunk_metadata(other_envelope, metadata)
    assert mismatch.value.reason_code == "METADATA_INDEX_MISMATCH"
    with pytest.raises(MetadataError) as document_engine:
        attach_chunk_metadata(
            run_baseline(snapshot, scope, run_id=RUN_ID, created_at_utc=CREATED_AT),
            metadata,
        )
    assert document_engine.value.reason_code == "METADATA_INDEX_MISMATCH"


def test_foreign_rows_and_extra_fields_never_reach_the_projection() -> None:
    body = b"checkout latency note.\n"
    row = _row(body=body, document_id="doc_allowlisted")
    files = {str(row["uri"]): body}

    def reason(rows: list[dict[str, object]]) -> str:
        with pytest.raises(SnapshotError) as raised:
            read_snapshot(SnapshotSelector(BATCH_ID, MANIFEST_VERSION), rows, files.get)
        return raised.value.reason_code

    foreign_batch = _row(body=body, document_id="doc_other", batch_id="batch_foreign")
    foreign_version = _row(
        body=body, document_id="doc_other", manifest_version="retrieval-other-v1"
    )
    forbidden_kind = _row(body=body, document_id="doc_other", kind="INCIDENT_REPORT")
    labelled = dict(row, expected_evidence="private label")
    labelled["uri"] = str(row["uri"])

    assert reason([row, foreign_batch]) == "SNAPSHOT_REVISION_MISMATCH"
    assert reason([row, foreign_version]) == "SNAPSHOT_REVISION_MISMATCH"
    assert reason([row, forbidden_kind]) == "SNAPSHOT_KIND_NOT_ALLOWED"
    assert reason([labelled]) == "SNAPSHOT_SCHEMA_INVALID"
