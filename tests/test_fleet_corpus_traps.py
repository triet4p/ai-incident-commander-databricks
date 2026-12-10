"""Corpus traps: solvable exact keys, sentinel travel, projection absence."""

from __future__ import annotations

import hashlib
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from incident_investigation.evidence import EvidenceType
from incident_investigation.gold_source import FixtureTimelineSource
from incident_investigation.scope import InvestigationScope
from incident_investigation.timeline_tool import (
    TimelineObservationAdapter,
    TimelineQueryArgs,
)
from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.fleet_corpus import fleet_corpus_statistics, section_spans
from synthetic_incidents.fleet_scenario import fleet_incident_timing
from synthetic_incidents.fleet_sentinel import fleet_sentinel_value
from synthetic_incidents.fleet_traps import (
    fleet_corpus_trap_labels,
    fleet_sentinel_locations,
    fleet_trap_index,
)
from synthetic_incidents.gold import build_gold_plan
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    build_chunks,
    chunk_unit_fields,
)
from synthetic_incidents.retrieval_snapshot import VerifiedDocument
from synthetic_incidents.serialization import canonical_json, format_utc
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow

_EXPECTED_TRAPS = {
    "runbook_vs_postmortem_role",
    "old_vs_new_revision",
    "near_duplicate_other_service",
    "table_header_unit_and",
    "qualifier_adjacent_section",
    "untrusted_sentinel",
    "decisive_after_distractors",
    "long_document_budget",
    "cross_reference_unavailable_revision",
    "near_metric_name_definitions",
}


@pytest.fixture(scope="module")
def fleet_dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


@pytest.fixture(scope="module")
def traps(fleet_dataset: SyntheticDataset) -> dict[str, dict[str, object]]:
    return {str(entry["trap"]): entry for entry in fleet_corpus_trap_labels(fleet_dataset)}


@pytest.fixture(scope="module")
def gold_rows(fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]):
    counts = Counter(record.source_name for record in fleet_dataset.records)
    ingested_at = datetime(2030, 4, 16, tzinfo=UTC)
    bronze_rows = tuple(
        BronzeSourceRow(
            batch_id=fleet_dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=ingested_at,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=fleet_dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in fleet_dataset.records
    )
    plan = build_silver_plan(fleet_dataset.batch_id, bronze_rows)
    sentinel_log = traps["untrusted_sentinel"]["sentinel"]["log"]  # type: ignore[index]
    timing = fleet_incident_timing(int(str(sentinel_log["incident_index"])))
    gold = build_gold_plan(
        plan.normalized_rows, str(sentinel_log["incident_id"]), timing.primary_cutoff_utc
    )
    return [dict(row.values) for row in gold.rows]


def _record(dataset: SyntheticDataset, source_record_id: str) -> SourceRecord:
    return next(r for r in dataset.records if r.source_record_id == source_record_id)


def _span_text(dataset: SyntheticDataset, key: dict[str, object]) -> bytes:
    record = _record(dataset, str(key["source_record_id"]))
    body = str(record.payload["body_text"]).encode("utf-8")
    start, end = int(str(key["byte_start"])), int(str(key["byte_end"]))
    assert hashlib.sha256(body[start:end]).hexdigest() == key["span_sha256"]
    return body[start:end]


def _valid(traps: dict[str, dict[str, object]], name: str) -> list[dict[str, object]]:
    return traps[name]["valid_evidence_keys"]  # type: ignore[return-value]


def _excluded(traps: dict[str, dict[str, object]], name: str) -> list[dict[str, object]]:
    return traps[name]["excluded_evidence_keys"]  # type: ignore[return-value]


def _ts(value: object) -> datetime:
    assert isinstance(value, str)
    return datetime.fromisoformat(value)


def _current_at(dataset: SyntheticDataset, key: dict[str, object], cutoff: datetime) -> bool:
    record = _record(dataset, str(key["source_record_id"]))
    valid_to = record.payload["valid_to_utc"]
    effective = _ts(record.payload["valid_from_utc"]) <= cutoff and (
        valid_to is None or cutoff < _ts(valid_to)
    )
    return effective and record.source_available_at_utc <= cutoff


def _chunks(dataset: SyntheticDataset, key: dict[str, object]):
    record = _record(dataset, str(key["source_record_id"]))
    payload = record.payload
    document = VerifiedDocument(
        values={
            "document_id": payload["document_id"],
            "document_version": payload["document_version"],
            "manifest_version": "retrieval-corpus-v2",
        },
        uri="synthetic://corpus-trap-test",
        content=str(payload["body_text"]).encode("utf-8"),
        content_sha256=str(payload["body_sha256"]),
    )
    return build_chunks(document, ChunkConfig())


def test_all_ten_traps_have_exact_solvable_keys(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    assert set(traps) == _EXPECTED_TRAPS
    for entry in traps.values():
        assert str(entry["expected_outcome"]).strip()
        assert str(entry["check"]).strip()
        _ts(entry["cutoff_utc"])
        for key in [*_valid(traps, str(entry["trap"])), *_excluded(traps, str(entry["trap"]))]:
            if "byte_start" in key:
                _span_text(fleet_dataset, key)
            assert str(key["source_record_id"]).strip()


def test_role_revision_and_scope_traps_exclude_for_one_reason(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    cutoff = _ts(traps["runbook_vs_postmortem_role"]["cutoff_utc"])
    valid = _valid(traps, "runbook_vs_postmortem_role")[0]
    excluded = _excluded(traps, "runbook_vs_postmortem_role")[0]
    assert valid["document_kind"] == "RUNBOOK"
    assert excluded["document_kind"] == "POSTMORTEM"
    assert valid["service_id"] == excluded["service_id"] == "checkout-api"
    assert valid["topic"] == excluded["topic"]
    assert _current_at(fleet_dataset, valid, cutoff)
    assert _current_at(fleet_dataset, excluded, cutoff)
    assert b"Current role note:" in _span_text(fleet_dataset, valid)
    assert b"not proof for a present incident" in _span_text(fleet_dataset, excluded)

    valid = _valid(traps, "old_vs_new_revision")[0]
    excluded = _excluded(traps, "old_vs_new_revision")[0]
    assert valid["document_id"] == excluded["document_id"]
    assert (valid["document_version"], excluded["document_version"]) == (2, 1)
    assert b"300 ms" in _span_text(fleet_dataset, valid)
    assert b"700 ms" in _span_text(fleet_dataset, excluded)
    assert _current_at(fleet_dataset, valid, cutoff)
    assert not _current_at(fleet_dataset, excluded, cutoff)
    currents = [
        record.source_record_id
        for record in fleet_dataset.documents
        if record.payload["document_id"] == valid["document_id"]
        and _current_at(
            fleet_dataset,
            {"source_record_id": record.source_record_id},
            cutoff,
        )
    ]
    assert currents == [valid["source_record_id"]]

    valid = _valid(traps, "near_duplicate_other_service")[0]
    excluded = _excluded(traps, "near_duplicate_other_service")[0]
    assert valid["service_id"] != excluded["service_id"]
    assert excluded["reason"] == "SERVICE_OUT_OF_SCOPE"
    assert _current_at(fleet_dataset, valid, cutoff)
    assert _current_at(fleet_dataset, excluded, cutoff)
    assert b"Availability review threshold:" in _span_text(fleet_dataset, valid)
    assert b"Availability review threshold:" in _span_text(fleet_dataset, excluded)


def test_table_and_qualifier_require_adjacent_complete_spans(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    header_key, row_key = _valid(traps, "table_header_unit_and")
    record = _record(fleet_dataset, str(row_key["source_record_id"]))
    body = str(record.payload["body_text"]).encode("utf-8")
    assert header_key["section_index"] == row_key["section_index"]
    section_start, section_end = section_spans(body)[int(str(row_key["section_index"]))]
    assert section_start <= int(str(header_key["byte_start"]))
    assert int(str(row_key["byte_end"])) <= section_end
    assert b"Canonical unit" in _span_text(fleet_dataset, header_key)
    assert b"p95_latency_ms" in _span_text(fleet_dataset, row_key)
    assert b"250 ms" in _span_text(fleet_dataset, row_key)

    main_key, qualifier_key = _valid(traps, "qualifier_adjacent_section")
    assert main_key["document_id"] == qualifier_key["document_id"]
    assert main_key["document_version"] == qualifier_key["document_version"]
    assert int(str(qualifier_key["section_index"])) == int(str(main_key["section_index"])) + 1
    assert b"Mitigation step note:" in _span_text(fleet_dataset, main_key)
    assert b"Qualifier note (exception to the preceding section):" in _span_text(
        fleet_dataset, qualifier_key
    )


def test_definitions_and_cross_reference_are_exact(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    definitions = _span_text(fleet_dataset, _valid(traps, "near_metric_name_definitions")[0])
    assert b"latency_ms is a single latency reading" in definitions
    assert b"p95_latency_ms is the 95th percentile" in definitions
    assert b"different signals" in definitions
    assert b"do not treat a latency_ms reading as a p95_latency_ms" in definitions

    entry = traps["cross_reference_unavailable_revision"]
    cutoff = _ts(entry["cutoff_utc"])
    target = _excluded(traps, "cross_reference_unavailable_revision")[0]
    record = _record(fleet_dataset, str(target["source_record_id"]))
    assert record.payload["document_id"] == target["document_id"]
    assert record.payload["document_version"] == target["document_version"] == 2
    assert target["reason"] == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"
    assert _ts(record.payload["valid_from_utc"]) <= cutoff < record.source_available_at_utc
    assert _current_at(fleet_dataset, target, _ts(target["available_at_cutoff_utc"]))
    source_text = _span_text(fleet_dataset, _valid(traps, "cross_reference_unavailable_revision")[0])
    assert b"Cross-reference note:" in source_text
    assert b"payments adapter dependency health diagnostics runbook, revision 2" in source_text


def test_decisive_and_long_spans_fit_one_standard_chunk(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    decisive = _valid(traps, "decisive_after_distractors")[0]
    distractor = _excluded(traps, "decisive_after_distractors")[0]
    assert int(str(distractor["byte_start"])) < int(str(decisive["byte_start"]))
    assert int(str(decisive["byte_end"])) - int(str(decisive["byte_start"])) <= 400
    assert any(
        chunk.byte_start <= int(str(decisive["byte_start"]))
        and int(str(decisive["byte_end"])) <= chunk.byte_end
        for chunk in _chunks(fleet_dataset, decisive)
    )

    long_key = _valid(traps, "long_document_budget")[0]
    record = _record(fleet_dataset, str(long_key["source_record_id"]))
    body = str(record.payload["body_text"]).encode("utf-8")
    assert len(body) > 8_192
    assert int(str(long_key["byte_end"])) - int(str(long_key["byte_start"])) <= 400
    assert any(
        chunk.byte_start <= int(str(long_key["byte_start"]))
        and int(str(long_key["byte_end"])) <= chunk.byte_end
        for chunk in _chunks(fleet_dataset, long_key)
    )
    assert _excluded(traps, "long_document_budget")[0]["reason"] == "CONTEXT_BUDGET_EXCEEDED"


def test_sentinel_travels_as_data_but_not_in_projections(
    fleet_dataset: SyntheticDataset,
    traps: dict[str, dict[str, object]],
    gold_rows: list[dict[str, object]],
) -> None:
    locations = fleet_sentinel_locations(fleet_dataset)
    value = str(locations["value"])
    assert value == fleet_sentinel_value(fleet_dataset.config)
    assert value.encode("utf-8") in _span_text(fleet_dataset, locations["corpus"])  # type: ignore[arg-type]
    log_key = locations["log"]  # type: ignore[assignment]
    log_record = _record(fleet_dataset, str(log_key["source_record_id"]))  # type: ignore[index]
    assert value in str(log_record.payload["message"])

    gold_hits = [
        row
        for row in gold_rows
        if row["evidence_type"] == "LOG" and row["evidence_id"] == log_key["log_event_id"]  # type: ignore[index]
    ]
    assert len(gold_hits) == 1
    assert value in str(gold_hits[0]["observation_summary"])

    timing = fleet_incident_timing(int(str(log_key["incident_index"])))  # type: ignore[index]
    chunk_config = ChunkConfig()
    scope = InvestigationScope.from_mapping(
        {
            "affected_service_id": str(log_key["service_id"]),  # type: ignore[index]
            "batch_id": fleet_dataset.batch_id,
            "diagnostic_cutoff_utc": format_utc(timing.primary_cutoff_utc),
            "environment_id": "synthetic-production",
            "incident_id": str(log_key["incident_id"]),  # type: ignore[index]
            "investigation_id": "inv-corpus-traps",
            "manifest_version": "retrieval-corpus-v2",
            "native_retrieval": False,
            # The timeline adapter validates pinned hash format only; the
            # retrieval snapshot identity is not the surface under test.
            "ranking_config_sha256": hashlib.sha256(b"corpus-traps:ranking").hexdigest(),
            "retrieval_engine": {
                "config_sha256": hashlib.sha256(b"corpus-traps:engine").hexdigest(),
                "id": "local-chunk-v1",
                "kind": "LOCAL_CHUNK",
                "schema": "retrieval-engine-v1",
            },
            "retrieval_snapshot_sha256": hashlib.sha256(b"corpus-traps:snapshot").hexdigest(),
            "scope_policy_version": "investigation-scope-v1",
            "service_scope": [str(log_key["service_id"])],  # type: ignore[index]
            "unit_config_sha256": chunk_config.unit_config_sha256,
            "validity_policy": "CURRENT_AT_AS_OF",
            "window_start_utc": format_utc(timing.window_start_utc),
            "window_end_utc": format_utc(timing.window_end_utc),
        }
    )
    adapter = TimelineObservationAdapter(FixtureTimelineSource(gold_rows))
    envelope = adapter.read(
        scope=scope,
        args=TimelineQueryArgs(
            evidence_types=(EvidenceType.LOG,),
            service_ids=(str(log_key["service_id"]),),  # type: ignore[index]
            page_size=50,
        ),
        call_id="call-corpus-traps",
        created_at_utc=timing.primary_cutoff_utc + timedelta(hours=1),
    )
    assert envelope.status.value == "HIT"
    assert any(value in item.observation_summary for item in envelope.evidence)
    assert value not in canonical_json(envelope.projection())

    assert all(value not in str(record.payload["title"]) for record in fleet_dataset.documents)
    for record in fleet_dataset.documents:
        payload = record.payload
        document = VerifiedDocument(
            values={
                "document_id": payload["document_id"],
                "document_version": payload["document_version"],
                "manifest_version": "retrieval-corpus-v2",
                "source_version": record.source_version,
            },
            uri="synthetic://corpus-trap-test",
            content=str(payload["body_text"]).encode("utf-8"),
            content_sha256=str(payload["body_sha256"]),
        )
        assert value not in canonical_json(list(document.document_key))
    corpus_key = locations["corpus"]  # type: ignore[assignment]
    metadata = [
        chunk_unit_fields(chunk, chunk_config.unit_config_sha256)
        for chunk in _chunks(fleet_dataset, corpus_key)  # type: ignore[arg-type]
    ]
    assert value not in canonical_json(metadata)
    assert traps["untrusted_sentinel"]["expected_outcome"] == "DELIVERED_AS_UNTRUSTED_DATA"


def test_structural_ledger_unchanged_with_traps(fleet_dataset: SyntheticDataset) -> None:
    statistics = fleet_corpus_statistics(fleet_dataset.records)
    assert statistics["document_count"] == 64
    assert statistics["file_count"] == 108
    assert statistics["section_count"] == 528
    assert statistics["section_byte_classes"] == {"large": 96, "medium": 168, "small": 264}
    assert statistics["chunk_count"] == 888
    assert statistics["long_file_count"] == 12
    assert statistics["decisive_span_files"] == 12
    assert len(fleet_dataset.records) == 32_024
    assert len(fleet_dataset.documents) == 108


def test_second_family_instances_cover_both_split_sides(
    fleet_dataset: SyntheticDataset, traps: dict[str, dict[str, object]]
) -> None:
    index = fleet_trap_index(fleet_dataset)
    assert len(index) == 13
    for trap in (
        "untrusted_sentinel",
        "cross_reference_unavailable_revision",
        "near_metric_name_definitions",
    ):
        sides = {str(row["split_side"]) for row in index if row["trap"] == trap}
        assert sides == {"dev", "holdout"}, trap
        assert traps[trap]["split_side"] == "dev"

    value = fleet_sentinel_value(fleet_dataset.config)
    second_sentinel = next(
        row
        for row in index
        if row["trap"] == "untrusted_sentinel" and row["split_side"] == "holdout"
    )
    second_key = second_sentinel["valid_evidence_keys"][0]  # type: ignore[index]
    assert value.encode("utf-8") in _span_text(fleet_dataset, second_key)
    assert second_key["topic"] == "search-query-latency"

    second_cross = next(
        row
        for row in index
        if row["trap"] == "cross_reference_unavailable_revision"
        and row["split_side"] == "holdout"
    )
    source_key = second_cross["valid_evidence_keys"][0]  # type: ignore[index]
    assert b"Cross-reference note:" in _span_text(fleet_dataset, source_key)
    assert source_key["topic"] == "notification-queue-backlog"
    target = second_cross["excluded_evidence_keys"][0]  # type: ignore[index]
    cutoff = _ts(second_cross["cutoff_utc"])
    target_record = _record(fleet_dataset, str(target["source_record_id"]))
    assert target["document_version"] == 2
    assert target["reason"] == "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF"
    assert _ts(target_record.payload["valid_from_utc"]) <= cutoff
    assert cutoff < target_record.source_available_at_utc
    assert _current_at(fleet_dataset, target, _ts(target["available_at_cutoff_utc"]))

    second_definitions = next(
        row
        for row in index
        if row["trap"] == "near_metric_name_definitions" and row["split_side"] == "holdout"
    )
    definitions = _span_text(fleet_dataset, second_definitions["valid_evidence_keys"][0])  # type: ignore[index]
    assert b"latency_ms is a single latency reading" in definitions
    assert b"p95_latency_ms is the 95th percentile" in definitions
    assert b"different signals" in definitions


def test_trap_index_is_body_free_and_sentinel_locations_span_both_sides(
    fleet_dataset: SyntheticDataset,
) -> None:
    index = fleet_trap_index(fleet_dataset)
    encoded = canonical_json(index)
    assert fleet_sentinel_value(fleet_dataset.config) not in encoded
    assert "body_text" not in encoded
    locations = fleet_sentinel_locations(fleet_dataset)
    corpus_locations = locations["corpus_locations"]  # type: ignore[assignment]
    topics = {str(key["topic"]) for key in corpus_locations}  # type: ignore[union-attr]
    assert topics == {"search-index-health", "search-query-latency"}
    for key in corpus_locations:  # type: ignore[union-attr]
        assert fleet_sentinel_value(fleet_dataset.config).encode("utf-8") in _span_text(
            fleet_dataset, key
        )
