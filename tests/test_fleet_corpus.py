"""Fleet corpus: ledger shape, chunking, revision intervals, and cutoff legs."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.fleet_corpus import (
    AVAILABLE_NOT_EFFECTIVE,
    EFFECTIVE_NOT_AVAILABLE,
    fleet_corpus_statistics,
    fleet_decisive_span,
    fleet_document_leg,
    fleet_document_pair,
)
from synthetic_incidents.fleet_labels import fleet_incident_evidence_labels
from synthetic_incidents.fleet_scenario import (
    fleet_affected_service_id,
    fleet_incident_timing,
)
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.retrieval_chunking import ChunkConfig, build_chunks
from synthetic_incidents.retrieval_snapshot import VerifiedDocument

_HEADING = re.compile(rb"(?m)^(#{1,6})[ \t]+")
_SAFE_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_BUDGET = 8_192


@pytest.fixture(scope="module")
def fleet_dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


def _ts(value: object) -> datetime:
    assert isinstance(value, str)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _sections(body: bytes) -> list[tuple[int, int]]:
    """Independent H1-H3 section spans for one body (no preamble allowed)."""
    starts = [match.start() for match in _HEADING.finditer(body) if len(match.group(1)) <= 3]
    assert starts and starts[0] == 0
    return [
        (start, starts[index + 1] if index + 1 < len(starts) else len(body))
        for index, start in enumerate(starts)
    ]


def _nearest_rank(values: list[int], percentile: float) -> int:
    ordered = sorted(values)
    return ordered[max(math.ceil(percentile * len(ordered)), 1) - 1]


def test_corpus_documents_families_revisions_and_sections_match_the_ledger(
    fleet_dataset: SyntheticDataset,
) -> None:
    documents = fleet_dataset.documents
    assert len(documents) == 108

    by_id: dict[str, list[dict[str, object]]] = defaultdict(list)
    for record in documents:
        by_id[str(record.payload["document_id"])].append(record.payload)
    assert len(by_id) == 64

    kind_by_id = {
        document_id: str(payloads[0]["document_kind"])
        for document_id, payloads in by_id.items()
    }
    assert Counter(kind_by_id.values()) == {"RUNBOOK": 48, "POSTMORTEM": 16}

    per_service: Counter[tuple[str, str]] = Counter()
    families: Counter[tuple[str, str]] = Counter()
    for payloads in by_id.values():
        first = payloads[0]
        per_service[(str(first["service_id"]), str(first["document_kind"]))] += 1
        families[(str(first["service_id"]), str(first["topic"]))] += 1
    assert set(families.values()) == {4}
    assert len(families) == 16
    for service in {service for service, _kind in per_service}:
        assert per_service[(service, "RUNBOOK")] == 6
        assert per_service[(service, "POSTMORTEM")] == 2

    revision_counts = Counter(len(payloads) for payloads in by_id.values())
    assert revision_counts == {1: 32, 2: 20, 3: 12}
    for kind, expected in (
        ("RUNBOOK", {1: 24, 2: 16, 3: 8}),
        ("POSTMORTEM", {1: 8, 2: 4, 3: 4}),
    ):
        assert Counter(
            len(payloads) for document_id, payloads in by_id.items() if kind_by_id[document_id] == kind
        ) == expected
    assert Counter(str(record.payload["document_kind"]) for record in documents) == {
        "RUNBOOK": 80,
        "POSTMORTEM": 28,
    }

    section_distribution: Counter[int] = Counter()
    class_counts: Counter[str] = Counter()
    table_sections = 0
    code_sections = 0
    for record in documents:
        payload = record.payload
        assert _SAFE_ID.fullmatch(str(payload["document_id"]))
        assert payload["document_kind"] in {"RUNBOOK", "POSTMORTEM"}
        assert str(payload["title"]).strip()
        assert str(payload["topic"]).strip()
        assert str(payload["service_id"]).strip()
        body_text = str(payload["body_text"])
        assert body_text.isascii()
        body = body_text.encode("utf-8")
        assert len(body) == len(body_text)
        assert payload["body_sha256"] == sha256(body).hexdigest()
        assert body.startswith(b"# ")
        assert not re.search(rb"(?m)^#{4,6}[ \t]", body)
        spans = _sections(body)
        section_distribution[len(spans)] += 1
        for start, end in spans:
            length = end - start
            if 200 <= length <= 600:
                class_counts["small"] += 1
            elif 601 <= length <= 1_200:
                class_counts["medium"] += 1
            elif 1_201 <= length <= 1_800:
                class_counts["large"] += 1
            else:  # pragma: no cover - failure message carries the lengths
                raise AssertionError(f"section length {length} outside every ledger class")
            if b"\n| --- |" in body[start:end]:
                table_sections += 1
            if b"\n```" in body[start:end]:
                code_sections += 1
    assert section_distribution == {3: 12, 4: 36, 5: 36, 6: 12, 8: 12}
    assert sum(section_distribution.elements()) == 528
    assert class_counts == {"small": 264, "medium": 168, "large": 96}
    assert 20 <= table_sections <= 80
    assert 20 <= code_sections <= 80


def test_corpus_chunking_budget_tokens_and_decisive_spans(fleet_dataset: SyntheticDataset) -> None:
    body_lengths: list[int] = []
    chunk_lengths: list[int] = []
    long_bodies: list[bytes] = []
    non_long_max = 0
    for record in fleet_dataset.documents:
        payload = record.payload
        body = str(payload["body_text"]).encode("utf-8")
        body_lengths.append(len(body))
        if len(body) > _BUDGET:
            long_bodies.append(body)
        else:
            non_long_max = max(non_long_max, len(body))
        expected_chunks = sum(-(-(end - start) // 600) for start, end in _sections(body))
        document = VerifiedDocument(
            values={
                "document_id": payload["document_id"],
                "document_version": payload["document_version"],
                "manifest_version": "retrieval-corpus-v2",
            },
            uri="synthetic://corpus-test",
            content=body,
            content_sha256=str(payload["body_sha256"]),
        )
        chunks = build_chunks(document, ChunkConfig())
        assert len(chunks) == expected_chunks
        chunk_lengths.extend(chunk.byte_end - chunk.byte_start for chunk in chunks)
        if len(body) > _BUDGET:
            span = fleet_decisive_span(body)
            assert span is not None
            start, end = span
            assert 0 < end - start <= 400
            assert body[start:end].startswith(b"Decision point:")
            assert any(
                chunk.byte_start <= start and end <= chunk.byte_end for chunk in chunks
            )

    assert len(chunk_lengths) == 888
    assert max(chunk_lengths) <= 600
    assert len(long_bodies) == 12
    for body in long_bodies:
        assert 9_608 <= len(body) <= 14_400
        assert len(_sections(body)) == 8
    assert non_long_max <= 7_200

    statistics = fleet_corpus_statistics(fleet_dataset.records)
    assert statistics["chunk_count"] == 888
    assert statistics["section_count"] == 528
    assert statistics["token_method"] == "bytes_div_4_ceil_v1"
    assert statistics["context_budget_bytes"] == _BUDGET
    assert statistics["body_bytes"] == {
        "p50": _nearest_rank(body_lengths, 0.50),
        "p95": _nearest_rank(body_lengths, 0.95),
        "max": max(body_lengths),
        "min": min(body_lengths),
    }
    assert statistics["chunk_bytes"] == {
        "p50": _nearest_rank(chunk_lengths, 0.50),
        "p95": _nearest_rank(chunk_lengths, 0.95),
        "max": max(chunk_lengths),
        "min": min(chunk_lengths),
    }
    assert statistics["estimated_body_tokens"] == sum(-(-length // 4) for length in body_lengths)
    assert statistics["estimated_chunk_tokens"] == sum(
        -(-length // 4) for length in chunk_lengths
    )
    assert statistics["decisive_span_files"] == 12
    assert statistics["long_body_bytes"] == {
        "min": min(len(body) for body in long_bodies),
        "max": max(len(body) for body in long_bodies),
    }


def test_corpus_revisions_are_contiguous_and_never_overlap(fleet_dataset: SyntheticDataset) -> None:
    by_id: dict[str, list[dict[str, object]]] = defaultdict(list)
    for record in fleet_dataset.documents:
        by_id[str(record.payload["document_id"])].append(record.payload)
        assert record.source_version == 1
    for payloads in by_id.values():
        ordered = sorted(payloads, key=lambda payload: int(str(payload["document_version"])))
        assert [int(str(payload["document_version"])) for payload in ordered] == list(
            range(1, len(ordered) + 1)
        )
        for previous, following in zip(ordered, ordered[1:], strict=False):
            valid_from = _ts(previous["valid_from_utc"])
            valid_to = _ts(previous["valid_to_utc"])
            assert valid_from < valid_to < _ts(following["valid_from_utc"])
        assert ordered[-1]["valid_to_utc"] is None


def test_cutoff_pair_and_document_legs_resolve_exactly(fleet_dataset: SyntheticDataset) -> None:
    labels = fleet_incident_evidence_labels(fleet_dataset)
    labels_text = str(labels)
    assert "deferred_to_corpus" not in labels_text
    assert "Deferred to the corpus" not in labels_text

    for index in (0, 3):
        timing = fleet_incident_timing(index)
        assert timing.secondary_cutoff_utc is not None
        service_id = fleet_affected_service_id(index)
        pair = fleet_document_pair(
            fleet_dataset.records,
            service_id=service_id,
            primary_cutoff_utc=timing.primary_cutoff_utc,
            secondary_cutoff_utc=timing.secondary_cutoff_utc,
        )
        effective_first, available_first = pair
        for record, direction in (
            (effective_first, "effective_not_available"),
            (available_first, "available_not_effective"),
        ):
            payload = record.payload
            assert payload["service_id"] == service_id
            assert payload["document_kind"] == "RUNBOOK"
            assert payload["document_version"] == 2
            valid_from = _ts(payload["valid_from_utc"])
            valid_to = payload["valid_to_utc"]
            if direction == "effective_not_available":
                assert valid_from <= timing.primary_cutoff_utc < record.source_available_at_utc
            else:
                assert record.source_available_at_utc <= timing.primary_cutoff_utc < valid_from
            assert valid_from <= timing.secondary_cutoff_utc
            assert valid_to is None or timing.secondary_cutoff_utc < _ts(valid_to)
            assert record.source_available_at_utc <= timing.secondary_cutoff_utc
        labelled = labels[index]["trap_evidence_keys"]["availability_validity_pair"]  # type: ignore[index]
        assert labelled["effective_not_available"]["source_record_id"] == effective_first.source_record_id  # type: ignore[index]
        assert labelled["available_not_effective"]["source_record_id"] == available_first.source_record_id  # type: ignore[index]
        assert labelled["effective_not_available"]["document_id"] == effective_first.payload["document_id"]  # type: ignore[index]

    leg4 = fleet_document_leg(
        fleet_dataset.records,
        service_id=fleet_affected_service_id(4),
        cutoff_utc=fleet_incident_timing(4).primary_cutoff_utc,
        direction=AVAILABLE_NOT_EFFECTIVE,
    )
    timing4 = fleet_incident_timing(4)
    assert timing4.secondary_cutoff_utc is not None
    assert leg4.payload["service_id"] == "payment-provider-sim"
    assert leg4.source_available_at_utc <= timing4.primary_cutoff_utc < _ts(leg4.payload["valid_from_utc"])
    assert _ts(leg4.payload["valid_from_utc"]) <= timing4.secondary_cutoff_utc
    gap4 = labels[4]["gap_detail"]["missing_evidence"]  # type: ignore[index]
    assert gap4["basis"] == "document_version_validity"
    assert gap4["required_key"]["source_record_id"] == leg4.source_record_id
    assert gap4["required_key"]["document_id"] == leg4.payload["document_id"]

    leg13 = fleet_document_leg(
        fleet_dataset.records,
        service_id=fleet_affected_service_id(13),
        cutoff_utc=fleet_incident_timing(13).primary_cutoff_utc,
        direction=EFFECTIVE_NOT_AVAILABLE,
    )
    timing13 = fleet_incident_timing(13)
    assert timing13.secondary_cutoff_utc is None
    assert leg13.payload["service_id"] == "profile-service"
    assert _ts(leg13.payload["valid_from_utc"]) <= timing13.primary_cutoff_utc < leg13.source_available_at_utc
    gap13 = labels[13]["gap_detail"]["missing_evidence"]  # type: ignore[index]
    assert gap13["basis"] == "document_version_availability"
    assert gap13["required_key"]["source_record_id"] == leg13.source_record_id
    assert gap13["required_key"]["document_id"] == leg13.payload["document_id"]
    assert gap13["required_key"]["document_version"] == leg13.payload["document_version"]


def test_corpus_is_deterministic_seed_sensitive_and_v1_documents_are_unchanged(
    fleet_dataset: SyntheticDataset,
) -> None:
    again = generate_dataset(GeneratorConfig(scenario="fleet-v2"))
    assert again.logical_sha256 == fleet_dataset.logical_sha256
    assert [record.payload for record in again.documents] == [
        record.payload for record in fleet_dataset.documents
    ]

    other_seed = generate_dataset(GeneratorConfig(scenario="fleet-v2", seed=43))
    assert other_seed.logical_sha256 != fleet_dataset.logical_sha256
    other_bodies = {str(record.payload["body_text"]) for record in other_seed.documents}
    fleet_bodies = {str(record.payload["body_text"]) for record in fleet_dataset.documents}
    assert other_bodies != fleet_bodies
    other_stats = fleet_corpus_statistics(other_seed.records)
    fleet_stats = fleet_corpus_statistics(fleet_dataset.records)
    for key in (
        "document_count",
        "file_count",
        "section_count",
        "section_byte_classes",
        "chunk_count",
        "long_file_count",
    ):
        assert other_stats[key] == fleet_stats[key]

    v1 = generate_dataset(GeneratorConfig(scenario="walkthrough-a"))
    assert len(v1.records) == 265
    assert len(v1.documents) == 5
    assert v1.batch_id == "batch-d4abd05d39f9e7f9df9935da"
    assert v1.logical_sha256 == "3df5c231219a6237e2f0b02008b46141f659e270e28259d64c210f052da2fc98"


def test_corpus_generation_fits_section_classes_for_overflow_seed(
    fleet_dataset: SyntheticDataset,
) -> None:
    # Seed 20261212 pushes one small section's optional feature table over
    # its byte-class ceiling; generation must still succeed, stay
    # deterministic, and keep the default seed's section class ledger.
    seeded = generate_dataset(GeneratorConfig(scenario="fleet-v2", seed=20261212))
    again = generate_dataset(GeneratorConfig(scenario="fleet-v2", seed=20261212))
    assert again.logical_sha256 == seeded.logical_sha256
    assert seeded.logical_sha256 != fleet_dataset.logical_sha256
    seeded_stats = fleet_corpus_statistics(seeded.records)
    fleet_stats = fleet_corpus_statistics(fleet_dataset.records)
    for key in (
        "document_count",
        "file_count",
        "section_count",
        "section_byte_classes",
        "chunk_count",
        "long_file_count",
    ):
        assert seeded_stats[key] == fleet_stats[key]


def test_corpus_statistics_helper_reports_the_fleet_ledger(fleet_dataset: SyntheticDataset) -> None:
    stats = fleet_corpus_statistics(fleet_dataset.records)
    assert stats["document_count"] == 64
    assert stats["runbook_document_count"] == 48
    assert stats["postmortem_document_count"] == 16
    assert stats["family_count"] == 16
    assert stats["documents_per_family"] == [4]
    assert stats["file_count"] == 108
    assert stats["revision_distribution"] == {"1": 32, "2": 20, "3": 12}
    assert stats["revision_distribution_by_kind"] == {
        "RUNBOOK": {"1": 24, "2": 16, "3": 8},
        "POSTMORTEM": {"1": 8, "2": 4, "3": 4},
    }
    assert stats["section_count_distribution"] == {
        "3": 12,
        "4": 36,
        "5": 36,
        "6": 12,
        "8": 12,
    }
    assert stats["section_byte_classes"] == {"large": 96, "medium": 168, "small": 264}
    assert stats["long_file_count"] == 12
    assert stats["non_long_max_body_bytes"] is not None
    assert int(str(stats["non_long_max_body_bytes"])) <= 7_200  # type: ignore[arg-type]
