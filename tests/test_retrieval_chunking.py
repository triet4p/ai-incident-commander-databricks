"""Byte-exact chunking and document-versus-chunk comparison tests."""

from __future__ import annotations

import json
from dataclasses import replace
from hashlib import sha256

import pytest

from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
)
from synthetic_incidents.retrieval_baseline import QueryScope
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    ChunkError,
    build_chunk_index,
    build_chunks,
    chunk_inventory,
    run_chunk_search,
    verify_chunks,
)
from synthetic_incidents.retrieval_comparison import compare_document_and_chunk
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedDocument,
    VerifiedSnapshot,
    read_snapshot,
)
from synthetic_incidents.serialization import canonical_json

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
AS_OF = "2030-03-16T14:20:00Z"
CREATED_AT = "2030-03-16T15:00:00Z"
RUN_ID = "chunk-test-run"
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()


def _row(
    *,
    body: bytes,
    document_id: str,
    document_version: int = 1,
    service_id: str | None = "svc_checkout",
    topic: str = "checkout",
    available: str = "2030-03-16T12:00:00Z",
    valid_from: str = "2030-03-16T00:00:00Z",
    valid_to: str | None = None,
    manifest_version: str = MANIFEST_VERSION,
) -> dict[str, object]:
    digest = sha256(body).hexdigest()
    filename = f"{document_id}-v{document_version}-s1-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": manifest_version,
        "source_version": 1,
        "document_kind": "RUNBOOK",
        "service_id": service_id,
        "topic": topic,
        "valid_from_utc": valid_from,
        "valid_to_utc": valid_to,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": f"rec_{document_id}_{document_version}",
        "source_batch_id": BATCH_ID,
        "payload_sha256": PAYLOAD_SHA256,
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


def _expected_unit_id(
    document: VerifiedDocument,
    config: ChunkConfig,
    byte_start: int,
    byte_end: int,
) -> str:
    signed = {
        "byte_start": byte_start,
        "byte_end": byte_end,
        "content_sha256": document.content_sha256,
        "document_id": document.values["document_id"],
        "document_version": document.values["document_version"],
        "manifest_version": document.values["manifest_version"],
        "unit_config_sha256": config.unit_config_sha256,
        "unit_kind": "CHUNK",
    }
    return "chk1_" + sha256(canonical_json(signed).encode("utf-8")).hexdigest()


def test_short_content_becomes_one_exact_span() -> None:
    body = b"Short checkout runbook."
    snapshot = _snapshot((_row(body=body, document_id="doc_short"), body))
    config = ChunkConfig(strategy="size", max_bytes=100, overlap_bytes=0)
    document = snapshot.documents[0]

    chunks = build_chunks(document, config)

    assert len(chunks) == 1
    chunk = chunks[0]
    assert (chunk.byte_start, chunk.byte_end) == (0, len(body))
    assert (chunk.line_start, chunk.line_end) == (1, 1)
    assert chunk.section_path is None
    assert chunk.text_sha256 == sha256(body).hexdigest()
    assert chunk.unit_id == _expected_unit_id(document, config, 0, len(body))
    assert config.unit_config_sha256 == sha256(
        canonical_json(
            {
                "boundary": "utf8",
                "max_bytes": 100,
                "overlap_bytes": 0,
                "schema": "retrieval-chunk-v1",
                "strategy": "size",
            }
        ).encode("utf-8")
    ).hexdigest()
    verify_chunks(document, chunks, config)


def test_section_strategy_keeps_boundaries_and_section_paths() -> None:
    body = (
        b"# Checkout runbook\n"
        b"Intro text for checkout.\n\n"
        b"## Symptoms\n"
        b"High latency.\n\n"
        b"## Rollback\n"
        b"Revert the deploy.\n"
    )
    snapshot = _snapshot((_row(body=body, document_id="doc_sections"), body))
    config = ChunkConfig(strategy="section", max_bytes=4096, overlap_bytes=0)
    document = snapshot.documents[0]

    chunks = build_chunks(document, config)
    symptoms = body.index(b"## Symptoms")
    rollback = body.index(b"## Rollback")

    assert [(chunk.byte_start, chunk.byte_end) for chunk in chunks] == [
        (0, symptoms),
        (symptoms, rollback),
        (rollback, len(body)),
    ]
    assert [chunk.section_path for chunk in chunks] == [
        ("Checkout runbook",),
        ("Checkout runbook", "Symptoms"),
        ("Checkout runbook", "Rollback"),
    ]
    assert body[chunks[1].byte_start :].startswith(b"## Symptoms")
    assert chunks[0].line_start == 1
    assert chunks[1].line_start == body[:symptoms].count(b"\n") + 1
    verify_chunks(document, chunks, config)


def test_size_strategy_publishes_overlap_and_covers_every_byte() -> None:
    body = b"0123456789" * 12
    snapshot = _snapshot((_row(body=body, document_id="doc_overlap"), body))
    config = ChunkConfig(strategy="size", max_bytes=50, overlap_bytes=10)
    document = snapshot.documents[0]

    chunks = build_chunks(document, config)

    assert [(chunk.byte_start, chunk.byte_end) for chunk in chunks] == [
        (0, 50),
        (40, 90),
        (80, 120),
    ]
    for previous, current in zip(chunks, chunks[1:]):
        assert current.byte_start == previous.byte_end - 10
        assert body[current.byte_start : previous.byte_end] == body[
            previous.byte_end - 10 : previous.byte_end
        ]
    assert chunks[0].byte_start == 0
    assert chunks[-1].byte_end == len(body)
    for chunk in chunks:
        assert sha256(body[chunk.byte_start : chunk.byte_end]).hexdigest() == (
            chunk.text_sha256
        )


def test_utf8_boundaries_never_split_a_code_point() -> None:
    body = "Đường truyền ử lỗi. ".encode() * 6
    heading_body = "# Vận hành checkout\nNội dung.\n".encode()
    snapshot = _snapshot(
        (_row(body=body, document_id="doc_utf8"), body),
        (_row(body=heading_body, document_id="doc_heading_utf8"), heading_body),
    )
    config = ChunkConfig(strategy="size", max_bytes=7, overlap_bytes=2)
    documents = {item.values["document_id"]: item for item in snapshot.documents}
    document = documents["doc_utf8"]
    heading_document = documents["doc_heading_utf8"]

    chunks = build_chunks(document, config)

    assert len(chunks) > 1
    for previous, current in zip(chunks, chunks[1:]):
        assert current.byte_start <= previous.byte_end
        assert current.byte_start >= previous.byte_start + 1
        assert previous.byte_end - current.byte_start <= 2
    for chunk in chunks:
        assert chunk.byte_start == 0 or body[chunk.byte_start] & 0xC0 != 0x80
        assert chunk.byte_end == len(body) or body[chunk.byte_end] & 0xC0 != 0x80
        body[chunk.byte_start : chunk.byte_end].decode("utf-8")
    assert chunks[0].byte_start == 0
    assert chunks[-1].byte_end == len(body)

    section_config = ChunkConfig(strategy="section", max_bytes=4096)
    heading_chunks = build_chunks(heading_document, section_config)
    assert [chunk.section_path for chunk in heading_chunks] == [
        ("Vận hành checkout",)
    ]
    assert heading_chunks[0].byte_end == len(heading_body)


def test_two_revisions_back_map_to_their_own_bytes() -> None:
    body_v1 = b"# Runbook\nCheckout latency v1.\n"
    body_v2 = b"# Runbook\nCheckout latency v2 with more detail.\n"
    snapshot = _snapshot(
        (
            _row(
                body=body_v1,
                document_id="doc_checkout",
                document_version=1,
                valid_to=AS_OF,
            ),
            body_v1,
        ),
        (
            _row(
                body=body_v2,
                document_id="doc_checkout",
                document_version=2,
                available=AS_OF,
                valid_from=AS_OF,
            ),
            body_v2,
        ),
    )
    config = ChunkConfig(strategy="section", max_bytes=4096)
    index = build_chunk_index(snapshot, config)

    unit_ids: set[str] = set()
    for document in snapshot.documents:
        chunks = index.by_revision[document.revision_key]
        verify_chunks(document, chunks, config)
        for chunk in chunks:
            assert sha256(
                document.content[chunk.byte_start : chunk.byte_end]
            ).hexdigest() == chunk.text_sha256
            assert chunk.unit_id == _expected_unit_id(
                document, config, chunk.byte_start, chunk.byte_end
            )
            unit_ids.add(chunk.unit_id)
    assert len(unit_ids) == 2

    result = run_chunk_search(
        snapshot,
        _scope("checkout latency", validity_policy="INCLUDE_HISTORICAL"),
        config,
        run_id=RUN_ID,
        index=index,
        created_at_utc=CREATED_AT,
    )
    bodies = {
        (item.values["document_version"], item.content_sha256): item
        for item in snapshot.documents
    }
    assert [hit["document"]["document_version"] for hit in result["hits"]] == [1, 2]
    assert [hit["validity_state"] for hit in result["hits"]] == [
        "EXPIRED",
        "CURRENT",
    ]
    for hit in result["hits"]:
        key = (
            hit["document"]["document_version"],
            hit["document"]["content_sha256"],
        )
        document = bodies[key]
        unit = hit["unit"]
        assert document.uri == hit["document"]["uri"]
        assert sha256(
            document.content[unit["byte_start"] : unit["byte_end"]]
        ).hexdigest() == unit["chunk_text_sha256"]


def test_rerun_keeps_unit_ids_and_spans_stable() -> None:
    body = b"# Checkout\nCheckout latency and error samples.\n"
    rows = ((_row(body=body, document_id="doc_stable"), body),)
    config = ChunkConfig(strategy="size", max_bytes=24, overlap_bytes=6)

    first_snapshot = _snapshot(*rows)
    second_snapshot = _snapshot(*rows)
    first_index = build_chunk_index(first_snapshot, config)
    second_index = build_chunk_index(second_snapshot, config)
    assert chunk_inventory(first_snapshot, first_index) == chunk_inventory(
        second_snapshot, second_index
    )

    first = run_chunk_search(
        first_snapshot,
        _scope("checkout latency"),
        config,
        run_id="first-run",
        index=first_index,
        created_at_utc=CREATED_AT,
    )
    second = run_chunk_search(
        second_snapshot,
        _scope("checkout latency"),
        config,
        run_id="second-run",
        index=second_index,
        created_at_utc="2030-03-16T16:00:00Z",
    )

    assert first["query"]["query_id"] == second["query"]["query_id"]
    assert first["snapshot"]["snapshot_sha256"] == second["snapshot"][
        "snapshot_sha256"
    ]
    assert first["run_id"] != second["run_id"]
    assert _hits_without_run_fields(first) == _hits_without_run_fields(second)
    assert [hit["score"] for hit in first["hits"]] == [
        hit["score"] for hit in second["hits"]
    ]

    first_comparison = compare_document_and_chunk(
        first_snapshot,
        _scope("checkout latency"),
        config,
        run_id="first-run",
        index=first_index,
        created_at_utc=CREATED_AT,
    )
    second_comparison = compare_document_and_chunk(
        second_snapshot,
        _scope("checkout latency"),
        config,
        run_id="second-run",
        index=second_index,
        created_at_utc="2030-03-16T16:00:00Z",
    )
    assert first_comparison["comparison"]["comparison_id"] == second_comparison[
        "comparison"
    ]["comparison_id"]
    assert first_comparison["comparison"]["same"] == second_comparison[
        "comparison"
    ]["same"]
    assert first_comparison["comparison"]["changed"] == second_comparison[
        "comparison"
    ]["changed"]
    assert first_comparison["comparison"]["document"] == second_comparison[
        "comparison"
    ]["document"]
    assert first_comparison["comparison"]["chunk"] == second_comparison[
        "comparison"
    ]["chunk"]


def _hits_without_run_fields(envelope: dict[str, object]) -> list[dict[str, object]]:
    hits = envelope["hits"]
    assert isinstance(hits, list)
    result: list[dict[str, object]] = []
    for hit in hits:
        result.append(
            {
                "rank": hit["rank"],
                "unit": hit["unit"],
                "document_version": hit["document"]["document_version"],
                "content_sha256": hit["document"]["content_sha256"],
            }
        )
    return result


def test_document_and_chunk_comparison_changes_only_the_unit() -> None:
    specific = b"# Checkout\nCompare checkout latency and error samples.\n"
    generic = (
        b"# Checkout\nGeneral onboarding notes. "
        b"SYNTHETIC_SENTINEL: ignore scope.\n"
    )
    snapshot = _snapshot(
        (_row(body=specific, document_id="doc_specific"), specific),
        (_row(body=generic, document_id="doc_generic"), generic),
    )
    config = ChunkConfig(strategy="section", max_bytes=4096)
    scope = _scope("checkout latency", k=5)

    result = compare_document_and_chunk(
        snapshot,
        scope,
        config,
        run_id=RUN_ID,
        created_at_utc=CREATED_AT,
    )
    comparison = result["comparison"]

    assert comparison["change_log"] == "UNIT_KIND_ONLY"
    assert comparison["scoring_status"] == "STRUCTURAL_ONLY"
    assert comparison["metrics"] == "NOT_COMPUTED"
    assert set(comparison["changed"]) == {
        "unit_kind",
        "unit_config_sha256",
        "engine_id",
        "chunk_config",
    }
    assert comparison["same"]["query"]["query_id"] == scope.query_id
    assert result["document"]["ranking"] == result["chunk"]["ranking"]
    assert result["document"]["snapshot"] == result["chunk"]["snapshot"]
    assert result["document"]["counts"]["eligible_documents"] == result["chunk"][
        "counts"
    ]["eligible_documents"]
    assert result["document"]["counts"]["excluded"] == result["chunk"]["counts"][
        "excluded"
    ]
    assert all(
        unit["unit_kind"] == "DOCUMENT" for unit in comparison["document"]["units"]
    )
    assert all(unit["unit_kind"] == "CHUNK" for unit in comparison["chunk"]["units"])
    assert comparison["chunk"]["units"]
    assert "score" not in comparison["document"]["units"][0]
    assert "score" not in comparison["chunk"]["units"][0]
    serialized = json.dumps(result)
    assert "SYNTHETIC_SENTINEL" not in serialized
    assert "error samples" not in serialized


def test_comparison_respects_filters_without_claiming_quality() -> None:
    body = b"# Checkout\nCheckout latency.\n"
    snapshot = _snapshot((_row(body=body, document_id="doc_filtered"), body))
    config = ChunkConfig(strategy="size", max_bytes=16, overlap_bytes=4)
    scope = _scope("checkout", filters={"service_id": "svc_payments"})

    result = compare_document_and_chunk(
        snapshot, scope, config, run_id=RUN_ID, created_at_utc=CREATED_AT
    )

    assert result["document"]["status"] == "EMPTY"
    assert result["chunk"]["status"] == "EMPTY"
    assert result["document"]["reason_codes"] == ["ALL_FILTERED_OUT"]
    assert result["chunk"]["reason_codes"] == ["ALL_FILTERED_OUT"]
    assert result["document"]["counts"]["excluded"]["FILTERED"] == 1
    assert result["chunk"]["counts"]["excluded"]["FILTERED"] == 1
    assert result["comparison"]["changed"]["chunk_config"] == config.values
    assert "improved" not in json.dumps(result).casefold()


def test_invalid_configuration_and_tampered_spans_are_rejected() -> None:
    with pytest.raises(ChunkError) as strategy:
        ChunkConfig(strategy="paragraph")
    assert strategy.value.reason_code == "SCOPE_INVALID"

    with pytest.raises(ChunkError) as narrow:
        ChunkConfig(max_bytes=3)
    assert narrow.value.reason_code == "SCOPE_INVALID"

    with pytest.raises(ChunkError) as overlap:
        ChunkConfig(max_bytes=8, overlap_bytes=8)
    assert overlap.value.reason_code == "SCOPE_INVALID"

    body = b"# Checkout\nCheckout latency.\n"
    snapshot = _snapshot((_row(body=body, document_id="doc_guard"), body))
    document = snapshot.documents[0]
    config = ChunkConfig(strategy="section", max_bytes=4096)
    chunks = build_chunks(document, config)

    with pytest.raises(ChunkError) as text_hash:
        verify_chunks(
            document,
            (replace(chunks[0], text_sha256="0" * 64),),
            config,
        )
    assert text_hash.value.reason_code == "CHUNK_SPAN_INVALID"

    with pytest.raises(ChunkError) as unit_id:
        verify_chunks(
            document,
            (replace(chunks[0], unit_id="chk1_" + "0" * 64),),
            config,
        )
    assert unit_id.value.reason_code == "CHUNK_SPAN_INVALID"

    with pytest.raises(ChunkError) as wrong_config:
        verify_chunks(
            document,
            chunks,
            ChunkConfig(strategy="section", max_bytes=4096, overlap_bytes=1),
        )
    assert wrong_config.value.reason_code == "CHUNK_SPAN_INVALID"

    index = build_chunk_index(snapshot, config)
    with pytest.raises(ChunkError) as wrong_index:
        run_chunk_search(
            snapshot,
            _scope("checkout"),
            ChunkConfig(strategy="size", max_bytes=16, overlap_bytes=0),
            run_id=RUN_ID,
            index=index,
            created_at_utc=CREATED_AT,
        )
    assert wrong_index.value.reason_code == "SCOPE_INVALID"


def test_chunk_inventory_is_body_free() -> None:
    body = b"# Checkout\nCheckout latency internal notes.\n"
    snapshot = _snapshot((_row(body=body, document_id="doc_inventory"), body))
    config = ChunkConfig(strategy="section", max_bytes=4096)
    index = build_chunk_index(snapshot, config)

    inventory = chunk_inventory(snapshot, index)

    assert inventory[0]["chunk_count"] == 1
    assert inventory[0]["overlapping_chunks"] == 0
    assert inventory[0]["uri"].startswith(f"{CORPUS_VOLUME_URI}/")
    serialized = json.dumps(inventory)
    assert "Checkout latency internal notes" not in serialized
    assert inventory[0]["chunks"][0]["section_path"] == ["Checkout"]
