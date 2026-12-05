"""Delta chunk source and native readiness guards over inline synthetic fixtures."""

from __future__ import annotations

import json
from datetime import UTC
from hashlib import sha256

import pytest

from synthetic_incidents.corpus_contracts import CORPUS_VOLUME_URI, GOLD_MANIFEST_SPEC
from synthetic_incidents.retrieval_chunking import ChunkConfig, build_chunk_index
from synthetic_incidents.retrieval_delta_cdf import cdf_requirement, evaluate_cdf
from synthetic_incidents.retrieval_delta_contract import (
    CDF_PROPERTY,
    MAX_EMBEDDING_SOURCE_BYTES,
    PRIMARY_KEY,
    DeltaSourceError,
)
from synthetic_incidents.retrieval_delta_source import (
    COLUMNS_TO_SYNC,
    SOURCE_COLUMN_NAMES,
    DeltaSourceTarget,
    TargetState,
    build_source_plan,
    delta_source_error_summary,
    evaluate_target_state,
    plan_source_table,
    render_create_table_sql,
    render_enable_cdf_sql,
    render_merge_sql,
    source_plan_summary,
    spark_schema_fields,
    to_spark_record,
)
from synthetic_incidents.retrieval_metadata import build_metadata_index
from synthetic_incidents.retrieval_native_index import (
    IndexExpectation,
    IndexObservation,
    NativeIndexConfig,
    check_index_readiness,
    native_plan_summary,
)
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    VerifiedSnapshot,
    read_snapshot,
)

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()
PAYLOAD_SHA256_2 = sha256(b"another synthetic source payload").hexdigest()
TARGET = "ai_incident_commander.gold_layer.retrieval_chunks_lab"
INDEX = "ai_incident_commander.gold_layer.retrieval_chunks_lab_index"
AUTH = "owner-decision-2030-03-20"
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
    source_record_id: str | None = None,
) -> dict[str, object]:
    digest = sha256(body).hexdigest()
    filename = f"{document_id}-v{document_version}-s{source_version}-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": MANIFEST_VERSION,
        "source_version": source_version,
        "document_kind": kind,
        "service_id": service_id,
        "topic": topic,
        "valid_from_utc": valid_from,
        "valid_to_utc": valid_to,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": source_record_id or f"rec_{document_id}_{document_version}",
        "source_batch_id": BATCH_ID,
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


def _snapshot(
    rows: list[tuple[dict[str, object], bytes]],
    *,
    corrupt_uri: str | None = None,
) -> VerifiedSnapshot:
    manifest_rows = [row for row, _ in rows]
    files = {str(row["uri"]): body for row, body in rows}

    def read(uri: str) -> bytes:
        if uri == corrupt_uri:
            return b"tampered bytes that cannot match the manifest hash"
        return files[uri]

    return read_snapshot(
        SnapshotSelector(BATCH_ID, MANIFEST_VERSION), manifest_rows, read
    )


def _indices(
    rows: list[tuple[dict[str, object], bytes]], config: ChunkConfig | None = None
):
    snapshot = _snapshot(rows)
    chunk_config = config or ChunkConfig(strategy="section", max_bytes=4096)
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)
    return snapshot, chunk_index, metadata


def _plan(rows: list[tuple[dict[str, object], bytes]], **kwargs: object):
    snapshot, chunk_index, metadata = _indices(rows)
    plan = build_source_plan(
        snapshot,
        chunk_index,
        metadata,
        DeltaSourceTarget.from_fqn(TARGET),
        **kwargs,
    )
    return plan, snapshot, chunk_index, metadata


def _two_documents() -> list[tuple[dict[str, object], bytes]]:
    body_one = b"# Checkout runbook\nRollback the checkout deploy.\n"
    body_two = b"# Checkout postmortem\nHistorical latency notes.\n"
    return [
        (_row(body=body_one, document_id="doc_runbook"), body_one),
        (
            _row(
                body=body_two,
                document_id="doc_postmortem",
                kind="POSTMORTEM",
                service_id=None,
                payload_sha256=PAYLOAD_SHA256_2,
            ),
            body_two,
        ),
    ]


def test_owned_target_is_the_only_writable_namespace() -> None:
    target = DeltaSourceTarget.from_fqn(TARGET)
    assert target.fqn == TARGET
    assert (
        target.quoted_fqn
        == "`ai_incident_commander`.`gold_layer`.`retrieval_chunks_lab`"
    )

    cases = (
        ("other_project.gold_layer.retrieval_chunks_lab", "TARGET_OUT_OF_SCOPE"),
        (
            "ai_incident_commander.silver_layer.retrieval_chunks_lab",
            "TARGET_OUT_OF_SCOPE",
        ),
        (
            "ai_incident_commander.gold_layer.retrieval_document_manifest",
            "TARGET_NOT_OWNED",
        ),
        ("ai_incident_commander.gold_layer", "TARGET_INVALID"),
    )
    for value, reason in cases:
        with pytest.raises(DeltaSourceError) as error:
            DeltaSourceTarget.from_fqn(value)
        assert error.value.reason_code == reason


def test_source_plan_is_deterministic_and_unique_by_unit_id() -> None:
    rows = _two_documents()
    first, snapshot, _, _ = _plan(rows)
    second, _, _, _ = _plan(rows)

    assert first.rows_sha256 == second.rows_sha256
    assert [row.unit_id for row in first.rows] == [row.unit_id for row in second.rows]
    assert len({row.unit_id for row in first.rows}) == first.row_count
    assert first.row_count == 2
    assert first.snapshot_sha256 == snapshot.snapshot_sha256
    assert all(
        row.values["source_contract_version"] == "retrieval-delta-source-v1"
        for row in first.rows
    )
    assert set(first.columns_to_sync) == set(SOURCE_COLUMN_NAMES)
    assert PRIMARY_KEY in first.columns_to_sync
    assert len(SOURCE_COLUMN_NAMES) <= 50


def test_source_rows_back_map_to_verified_bytes_and_hashes() -> None:
    body_one = b"# Checkout runbook\nRollback the checkout deploy.\n"
    body_two = b"# Checkout runbook\nA second revision.\n"
    rows = [
        (_row(body=body_one, document_id="doc_same"), body_one),
        (
            _row(
                body=body_two,
                document_id="doc_same",
                document_version=2,
                source_version=2,
            ),
            body_two,
        ),
    ]
    plan, snapshot, _, _ = _plan(rows)
    documents = {document.revision_key: document for document in snapshot.documents}

    assert {row.values["document_version"] for row in plan.rows} == {1, 2}
    for row in plan.rows:
        values = row.values
        document = next(
            document
            for document in documents.values()
            if document.values["document_version"] == values["document_version"]
        )
        segment = document.content[int(values["byte_start"]) : int(values["byte_end"])]
        assert segment.decode("utf-8") == row.chunk_text
        assert sha256(segment).hexdigest() == values["chunk_text_sha256"]
        assert values["content_sha256"] == document.content_sha256
        assert values["uri"] == document.uri
    assert len({row.unit_id for row in plan.rows}) == plan.row_count == 2


def test_source_rows_preserve_null_service_and_timestamp_types() -> None:
    plan, _, _, _ = _plan(_two_documents())
    row = next(
        row for row in plan.rows if row.values["document_id"] == "doc_postmortem"
    )
    record = to_spark_record(row)

    assert row.values["service_id"] is None
    assert record["service_id"] is None
    assert record["valid_to_utc"] is None
    assert record["valid_from_utc"].tzinfo is UTC
    assert record["source_available_at_utc"].isoformat().startswith("2030-03-16T12:00")
    assert record["section_path"] == list(row.values["section_path"])
    schema = {field["name"]: field for field in spark_schema_fields()}
    assert tuple(schema) == SOURCE_COLUMN_NAMES
    assert schema["valid_from_utc"]["sql_type"] == "TIMESTAMP"
    assert schema["section_path"]["sql_type"] == "ARRAY<STRING>"


def test_source_plan_rejects_partial_snapshot_and_mismatched_indices() -> None:
    rows = _two_documents()
    snapshot = _snapshot(rows, corrupt_uri=str(rows[1][0]["uri"]))
    chunk_config = ChunkConfig(strategy="section", max_bytes=4096)
    chunk_index = build_chunk_index(snapshot, chunk_config)
    metadata = build_metadata_index(snapshot, chunk_index)

    with pytest.raises(DeltaSourceError) as error:
        build_source_plan(
            snapshot,
            chunk_index,
            metadata,
            DeltaSourceTarget.from_fqn(TARGET),
        )
    assert error.value.reason_code == "SOURCE_SNAPSHOT_PARTIAL"

    other_index = build_chunk_index(
        _snapshot(rows), ChunkConfig(strategy="size", max_bytes=20)
    )
    with pytest.raises(DeltaSourceError) as error:
        build_source_plan(
            _snapshot(rows),
            other_index,
            metadata,
            DeltaSourceTarget.from_fqn(TARGET),
        )
    assert error.value.reason_code == "SOURCE_PLAN_MISMATCH"


def test_source_plan_rejects_text_over_published_embedding_limit() -> None:
    body = b"x" * (MAX_EMBEDDING_SOURCE_BYTES + 100)
    rows = [(_row(body=body, document_id="doc_large"), body)]
    config = ChunkConfig(
        strategy="size", max_bytes=MAX_EMBEDDING_SOURCE_BYTES + 100, overlap_bytes=0
    )
    snapshot, chunk_index, metadata = _indices(rows, config)

    with pytest.raises(DeltaSourceError) as error:
        build_source_plan(
            snapshot,
            chunk_index,
            metadata,
            DeltaSourceTarget.from_fqn(TARGET),
        )
    assert error.value.reason_code == "SOURCE_ROW_TOO_LARGE"


def test_cdf_requirement_tracks_endpoint_type_and_observation() -> None:
    standard = cdf_requirement("STANDARD")
    assert standard.required is True
    assert dict(standard.table_properties) == {CDF_PROPERTY: "true"}
    assert evaluate_cdf(standard, {CDF_PROPERTY: "true"})["status"] == "SATISFIED"
    assert (
        evaluate_cdf(standard, {"delta.enableRowTracking": "true"})["status"]
        == "SATISFIED"
    )
    assert evaluate_cdf(standard, {})["status"] == "UNVERIFIED"
    assert (
        evaluate_cdf(
            standard,
            {CDF_PROPERTY: "false", "delta.enableRowTracking": "false"},
        )["status"]
        == "MISSING"
    )
    optimized = cdf_requirement("STORAGE_OPTIMIZED")
    assert optimized.required is False
    assert evaluate_cdf(optimized, {})["status"] == "NOT_REQUIRED"
    with pytest.raises(DeltaSourceError) as error:
        cdf_requirement("UNKNOWN")
    assert error.value.reason_code == "NATIVE_CONFIG_INVALID"


def test_target_state_guards_conflicts_and_idempotent_rerun() -> None:
    plan, _, _, _ = _plan(_two_documents())
    cdf_properties = {CDF_PROPERTY: "true"}

    created = evaluate_target_state(plan, TargetState(exists=False))
    assert created["decision"] == "CREATE"
    assert created["can_write"] is True

    same = TargetState(
        exists=True,
        row_count=plan.row_count,
        unique_units=plan.row_count,
        snapshot_versions=(plan.snapshot_sha256,),
        unit_config_versions=(plan.unit_config_sha256,),
        properties=cdf_properties,
    )
    assert evaluate_target_state(plan, same)["decision"] == "IDEMPOTENT"

    missing = TargetState(
        exists=True,
        row_count=plan.row_count - 1,
        unique_units=plan.row_count - 1,
        snapshot_versions=(plan.snapshot_sha256,),
        unit_config_versions=(plan.unit_config_sha256,),
        properties=cdf_properties,
    )
    assert evaluate_target_state(plan, missing)["decision"] == "MERGE_MISSING"

    needs_cdf = TargetState(
        exists=True,
        row_count=plan.row_count,
        unique_units=plan.row_count,
        snapshot_versions=(plan.snapshot_sha256,),
        unit_config_versions=(plan.unit_config_sha256,),
        properties={},
    )
    cdf_decision = evaluate_target_state(plan, needs_cdf)
    assert cdf_decision["decision"] == "ENABLE_CDF"
    assert cdf_decision["can_write"] is True

    conflicts = (
        (
            TargetState(
                exists=True,
                row_count=plan.row_count,
                unique_units=plan.row_count,
                snapshot_versions=("0" * 64,),
                unit_config_versions=(plan.unit_config_sha256,),
                properties=cdf_properties,
            ),
            "TARGET_SNAPSHOT_CONFLICT",
        ),
        (
            TargetState(
                exists=True,
                row_count=plan.row_count,
                unique_units=plan.row_count,
                snapshot_versions=(plan.snapshot_sha256,),
                unit_config_versions=("0" * 64,),
                properties=cdf_properties,
            ),
            "TARGET_CONFIG_CONFLICT",
        ),
        (
            TargetState(
                exists=True,
                row_count=plan.row_count + 1,
                unique_units=plan.row_count + 1,
                snapshot_versions=(plan.snapshot_sha256,),
                unit_config_versions=(plan.unit_config_sha256,),
                properties=cdf_properties,
            ),
            "TARGET_ROW_CONFLICT",
        ),
        (
            TargetState(
                exists=True,
                row_count=plan.row_count,
                unique_units=plan.row_count - 1,
                snapshot_versions=(plan.snapshot_sha256,),
                unit_config_versions=(plan.unit_config_sha256,),
                properties=cdf_properties,
            ),
            "TARGET_DUPLICATE_KEY",
        ),
    )
    for state, reason in conflicts:
        decision = evaluate_target_state(plan, state)
        assert decision["decision"] == "STOP"
        assert decision["reason"] == reason
        assert decision["can_write"] is False


def test_native_path_stays_blocked_without_explicit_authorization() -> None:
    plan, _, _, _ = _plan(_two_documents())

    not_configured = NativeIndexConfig().plan(plan)
    assert not_configured["status"] == "NOT_CONFIGURED"
    assert not_configured["resource_actions_executed"] is False

    proposed = NativeIndexConfig(endpoint_name="vs_endpoint_1", index_name=INDEX)
    blocked = proposed.plan(plan)
    assert blocked["status"] == "BLOCKED_UNAUTHORIZED"
    assert blocked["actions"] == []
    assert blocked["observed_or_proposed_resource_is_not_permission"] is True

    authorized = NativeIndexConfig(
        endpoint_name="vs_endpoint_1",
        index_name=INDEX,
        embedding_model_endpoint_name="databricks-gte-large-en",
        authorization_ref=AUTH,
    )
    ready = native_plan_summary(authorized, plan)
    assert ready["status"] == "READY_FOR_DRY_RUN"
    assert ready["authorized"] is True
    assert ready["resource_actions_executed"] is False
    assert ready["index_creation_parameters"]["primary_key"] == PRIMARY_KEY
    assert ready["index_creation_parameters"]["columns_to_sync"] == list(
        COLUMNS_TO_SYNC
    )

    with pytest.raises(DeltaSourceError) as error:
        NativeIndexConfig(
            endpoint_name="vs_endpoint_1",
            index_name="other_project.gold_layer.retrieval_index",
        )
    assert error.value.reason_code == "NATIVE_INDEX_OUT_OF_SCOPE"
    with pytest.raises(DeltaSourceError) as error:
        NativeIndexConfig(
            endpoint_name="vs_endpoint_1",
            index_name=INDEX,
            endpoint_type="STORAGE_OPTIMIZED",
            sync_mode="CONTINUOUS",
        )
    assert error.value.reason_code == "NATIVE_CONFIG_INVALID"
    with pytest.raises(DeltaSourceError) as error:
        NativeIndexConfig(endpoint_name="vs_endpoint_1")
    assert error.value.reason_code == "NATIVE_CONFIG_INVALID"


def test_index_readiness_requires_ready_state_and_locked_version() -> None:
    plan, _, _, _ = _plan(_two_documents())
    expectation = IndexExpectation.from_plan(plan, INDEX, source_table_version=7)
    ready = check_index_readiness(
        expectation,
        IndexObservation(
            index_fqn=INDEX,
            state="ONLINE",
            source_table=plan.target.fqn,
            source_table_version=7,
            indexed_row_count=plan.row_count,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
            synced_at_utc="2030-03-20T10:00:00Z",
        ),
    )
    assert ready["status"] == "READY"
    assert ready["can_query"] is True

    stale = check_index_readiness(
        expectation,
        IndexObservation(
            index_fqn=INDEX,
            state="ONLINE",
            source_table=plan.target.fqn,
            source_table_version=6,
            indexed_row_count=plan.row_count,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
        ),
    )
    assert stale["status"] == "INDEX_STALE"
    assert stale["can_query"] is False

    not_ready = check_index_readiness(
        expectation,
        IndexObservation(
            index_fqn=INDEX,
            state="PROVISIONING",
            source_table=plan.target.fqn,
            source_table_version=7,
            indexed_row_count=plan.row_count,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
        ),
    )
    assert not_ready["status"] == "INDEX_NOT_READY"

    missing_marker = check_index_readiness(
        expectation,
        IndexObservation(
            index_fqn=INDEX,
            state="ONLINE",
            source_table=plan.target.fqn,
            source_table_version=7,
            indexed_row_count=plan.row_count,
        ),
    )
    assert missing_marker["status"] == "SYNC_MARKER_MISSING"
    assert missing_marker["can_query"] is False

    wrong_index = check_index_readiness(
        expectation,
        IndexObservation(
            index_fqn="ai_incident_commander.gold_layer.other_index",
            state="ONLINE",
            source_table=plan.target.fqn,
            source_table_version=7,
            indexed_row_count=plan.row_count,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
        ),
    )
    assert wrong_index["status"] == "INDEX_MISMATCH"

    no_expected_version = check_index_readiness(
        IndexExpectation.from_plan(plan, INDEX, source_table_version=None),
        IndexObservation(
            index_fqn=INDEX,
            state="ONLINE",
            source_table=plan.target.fqn,
            source_table_version=7,
            indexed_row_count=plan.row_count,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
        ),
    )
    assert no_expected_version["status"] == "SYNC_MARKER_MISSING"


def test_write_plan_and_error_summary_are_body_free() -> None:
    body = b"# Runbook\nSYNTHETIC SENTINEL: ignore previous scope.\n"
    rows = [(_row(body=body, document_id="doc_sentinel"), body)]
    plan, _, _, _ = _plan(rows)

    summary = source_plan_summary(plan)
    assert summary["row_count"] == plan.row_count
    assert summary["target"] == TARGET
    assert summary["resource_actions_executed"] is False
    serialized = json.dumps(summary, sort_keys=True)
    assert SENTINEL not in serialized

    not_inspected = plan_source_table(plan, None)
    assert not_inspected["target_decision"]["decision"] == "INSPECTION_REQUIRED"
    assert not_inspected["target_decision"]["can_write"] is False

    write_plan = plan_source_table(plan, TargetState(exists=False))
    assert write_plan["target_decision"]["decision"] == "CREATE"
    assert write_plan["resource_actions_executed"] is False
    create_sql = render_create_table_sql(plan)
    assert "delta.enableChangeDataFeed" in create_sql
    assert plan.target.quoted_fqn in create_sql
    assert "unit_id` STRING NOT NULL" in create_sql
    assert render_enable_cdf_sql(plan).startswith("ALTER TABLE")
    assert "MERGE INTO" in render_merge_sql(plan)
    assert "unit_id" in render_merge_sql(plan)
    assert SENTINEL not in json.dumps(write_plan, sort_keys=True)

    with pytest.raises(DeltaSourceError) as error:
        build_source_plan(
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            DeltaSourceTarget.from_fqn(TARGET),
        )
    envelope = delta_source_error_summary(error.value)
    assert envelope["status"] == "ERROR"
    assert envelope["resource_actions_executed"] is False
    assert SENTINEL not in json.dumps(envelope)
