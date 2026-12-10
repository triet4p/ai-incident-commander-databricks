"""Fleet v2 corpus publication guards, chunk materialization, span costs.

Local evidence only: a fake Volume/SQL corpus store plus the real corpus
plan and chunk builders over the generated fleet batch. No workspace,
index, or embedding is touched; live publication is a separate gate.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.bronze import ColumnMetadata, TableMetadata
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.corpus import CorpusConflictError, build_corpus_plan
from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_COMMENT,
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    MAX_CORPUS_DOCUMENT_BYTES,
    CorpusInspection,
    CorpusManifestRow,
    CorpusVolumeMetadata,
    RETRIEVAL_DOCUMENT_KINDS,
)
from synthetic_incidents.fleet_corpus_publish import (
    STANDARD_CHUNK_CONFIG,
    FleetCorpusPublishError,
    long_document_span_sets,
    materialize_fleet_chunks,
    measure_span_set_costs,
    publish_fleet_corpus,
    summarize_span_costs,
    trap_span_sets,
    verify_fleet_silver_documents,
)
from synthetic_incidents.fleet_traps import fleet_corpus_trap_labels
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.retrieval_chunking import ChunkConfig
from synthetic_incidents.retrieval_snapshot import (
    SnapshotSelector,
    UnverifiedDocument,
    read_snapshot,
)
from synthetic_incidents.retrieval_snapshot_sql import build_snapshot_query_sql
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow, SilverRow

INGESTED_AT = datetime(2026, 12, 10, tzinfo=UTC)
CURRENT_USER = "workspace-user"
V2 = "retrieval-corpus-v2"


def _silver_documents(dataset: SyntheticDataset) -> tuple[SilverRow, ...]:
    counts = Counter(record.source_name for record in dataset.records)
    rows = tuple(
        BronzeSourceRow(
            batch_id=dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=canonical_json(record.payload),
            payload_sha256=sha256(canonical_json(record.payload).encode("utf-8")).hexdigest(),
            ingested_at_utc=INGESTED_AT,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in dataset.records
    )
    plan = build_silver_plan(dataset.batch_id, rows)
    return tuple(
        row for row in plan.normalized_rows if row.table_name == "document_version"
    )


def _volume() -> CorpusVolumeMetadata:
    return CorpusVolumeMetadata(
        "ai_incident_commander",
        "bronze_layer",
        "incident_corpus",
        "MANAGED",
        CURRENT_USER,
        CORPUS_VOLUME_COMMENT,
    )


def _manifest_table() -> TableMetadata:
    return TableMetadata(
        GOLD_MANIFEST_SPEC.name,
        "MANAGED",
        "DELTA",
        CURRENT_USER,
        GOLD_MANIFEST_SPEC.owner_comment,
        tuple(
            ColumnMetadata(column.name, column.data_type, column.nullable)
            for column in GOLD_MANIFEST_SPEC.columns
        ),
    )


class MemoryCorpusStore:
    """Fake Volume + Gold manifest store with the shared corpus protocol."""

    def __init__(
        self,
        rows: tuple[SilverRow, ...],
        *,
        corrupt_first_read: bool = False,
    ) -> None:
        self.rows = rows
        self.inspection = CorpusInspection(CURRENT_USER, _volume(), None)
        self.files: dict[str, bytes] = {}
        self.manifest: dict[tuple[object, ...], dict[str, object]] = {}
        self.manifest_merge_count = 0
        self.corrupt_first_read = corrupt_first_read

    def inspect(self) -> CorpusInspection:
        return self.inspection

    def load_documents(self, batch_id: str) -> tuple[SilverRow, ...]:
        return self.rows

    def preflight_manifest(self, plan, inspection) -> None:  # type: ignore[no-untyped-def]
        expected = {row.key: row.values for row in plan.manifest_rows}
        for key, values in self.manifest.items():
            if values["document_kind"] not in RETRIEVAL_DOCUMENT_KINDS:
                raise CorpusConflictError("Existing manifest has a forbidden kind")
            if key in expected and values != expected[key]:
                raise CorpusConflictError("Existing manifest row conflicts with the plan")

    def ensure_volume(self, inspection) -> CorpusVolumeMetadata:  # type: ignore[no-untyped-def]
        volume = inspection.volume or _volume()
        self.inspection = replace(self.inspection, volume=volume)
        return volume

    def write_document(self, uri: str, content: bytes) -> None:
        existing = self.files.get(uri)
        if existing is not None:
            if existing != content:
                raise CorpusConflictError("Existing immutable file has different content")
            return
        self.files[uri] = content

    def read_document(self, uri: str) -> bytes:
        content = self.files[uri]
        if self.corrupt_first_read:
            self.corrupt_first_read = False
            return content + b"corrupted"
        return content

    def create_manifest_if_missing(self, inspection) -> None:  # type: ignore[no-untyped-def]
        if inspection.manifest_table is None:
            self.inspection = replace(self.inspection, manifest_table=_manifest_table())

    def merge_manifest(self, plan) -> None:  # type: ignore[no-untyped-def]
        self.manifest_merge_count += 1
        for row in plan.manifest_rows:
            existing = self.manifest.get(row.key)
            if existing is not None and existing != row.values:
                raise CorpusConflictError("Existing manifest row changed")
            self.manifest.setdefault(row.key, dict(row.values))

    def verify_manifest(self, plan) -> None:  # type: ignore[no-untyped-def]
        expected = {row.key: row.values for row in plan.manifest_rows}
        actual = {key: values for key, values in self.manifest.items() if key in expected}
        if actual != expected:
            raise CorpusConflictError("Manifest read-back differs from plan")


@pytest.fixture(scope="module")
def fleet_dataset() -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2"))


@pytest.fixture(scope="module")
def silver_documents(fleet_dataset: SyntheticDataset) -> tuple[SilverRow, ...]:
    return _silver_documents(fleet_dataset)


@pytest.fixture(scope="module")
def published(fleet_dataset, silver_documents):
    store = MemoryCorpusStore(silver_documents)
    result = publish_fleet_corpus(store, fleet_dataset.batch_id)
    return SimpleNamespace(store=store, result=result)


def test_silver_documents_resolve_to_108_v2_files(fleet_dataset, silver_documents) -> None:
    plan = verify_fleet_silver_documents(fleet_dataset.batch_id, silver_documents)
    assert len(plan.documents) == 108
    assert len({row.values["document_id"] for row in plan.manifest_rows}) == 64
    kinds = Counter(str(row.values["document_kind"]) for row in plan.manifest_rows)
    assert kinds == {"RUNBOOK": 80, "POSTMORTEM": 28}
    for row in plan.manifest_rows:
        assert row.values["manifest_version"] == V2
        assert row.values["source_batch_id"] == fleet_dataset.batch_id
        assert str(row.values["uri"]).startswith(f"{CORPUS_VOLUME_URI}/")
    for document in plan.documents:
        # build_corpus_plan already enforces these; pin them at the fleet layer.
        assert len(document.content) <= MAX_CORPUS_DOCUMENT_BYTES
        assert sha256(document.content).hexdigest() == document.content_sha256


def test_verify_rejects_wrong_count_v1_selector_and_foreign_batch(
    fleet_dataset, silver_documents
) -> None:
    with pytest.raises(FleetCorpusPublishError, match="108 document_version"):
        verify_fleet_silver_documents(fleet_dataset.batch_id, silver_documents[:-1])
    with pytest.raises(FleetCorpusPublishError, match="retrieval-corpus-v2"):
        verify_fleet_silver_documents(
            fleet_dataset.batch_id, silver_documents, manifest_version="retrieval-corpus-v1"
        )
    with pytest.raises(FleetCorpusPublishError, match="different batch"):
        verify_fleet_silver_documents("batch-" + "b" * 24, silver_documents)


def test_publish_materializes_108_files_108_rows_888_chunks(published, fleet_dataset) -> None:
    store, result = published.store, published.result
    assert len(store.files) == 108
    assert len(store.manifest) == 108
    assert {values["manifest_version"] for values in store.manifest.values()} == {V2}
    assert {values["source_batch_id"] for values in store.manifest.values()} == {
        fleet_dataset.batch_id
    }
    assert result.snapshot.selector == SnapshotSelector(fleet_dataset.batch_id, V2)
    assert result.snapshot.status == "VERIFIED"
    assert result.total_chunks == 888
    assert len(result.corpus_entries) == 108
    assert len(result.chunk_entries) == 108
    assert sum(entry.chunk_count for entry in result.chunk_entries) == 888
    for entry in result.corpus_entries:
        assert store.files[entry.uri]
        assert sha256(store.files[entry.uri]).hexdigest() == entry.content_sha256
        expected = (
            f"{CORPUS_VOLUME_URI}/{entry.document_id}-v{entry.document_version}"
            f"-s{entry.source_version}-{entry.content_sha256}.md"
        )
        assert entry.uri == expected
    # Span coverage: chunks tile [0, len) with no gaps and no overlap.
    for item in result.inventory:
        chunks = item["chunks"]  # type: ignore[assignment]
        assert chunks[0]["byte_start"] == 0  # type: ignore[index]
        for previous, current in zip(chunks, chunks[1:], strict=False):  # type: ignore[arg-type]
            assert current["byte_start"] == previous["byte_end"]  # type: ignore[index]
            assert current["section_path"] is not None  # type: ignore[index]


def test_materialization_is_deterministic_and_config_pinned(published) -> None:
    again = materialize_fleet_chunks(published.result.snapshot)
    assert again.inventory == published.result.inventory
    assert again.total_chunks == 888
    assert STANDARD_CHUNK_CONFIG.values == {
        "boundary": "utf8",
        "max_bytes": 600,
        "overlap_bytes": 0,
        "schema": "retrieval-chunk-v1",
        "strategy": "section",
    }
    with pytest.raises(FleetCorpusPublishError, match="pinned"):
        materialize_fleet_chunks(
            published.result.snapshot,
            ChunkConfig(strategy="size", max_bytes=600, overlap_bytes=0, boundary="utf8"),
        )


def test_readback_corruption_stops_before_manifest_merge(
    fleet_dataset, silver_documents
) -> None:
    store = MemoryCorpusStore(silver_documents, corrupt_first_read=True)
    with pytest.raises(CorpusConflictError, match="read-back"):
        publish_fleet_corpus(store, fleet_dataset.batch_id)
    assert store.manifest_merge_count == 0
    assert store.manifest == {}


def test_partial_snapshot_is_not_materialized(published) -> None:
    partial = replace(
        published.result.snapshot,
        status="PARTIAL",
        unverified=(
            UnverifiedDocument("doc-x", 1, "HASH", "DOCUMENT_UNVERIFIED"),
        ),
    )
    with pytest.raises(FleetCorpusPublishError, match="not fully verified"):
        materialize_fleet_chunks(partial)


def test_decisive_span_costs_cover_long_files_and_trap_sets(published, fleet_dataset) -> None:
    snapshot, index = published.result.snapshot, published.result.index
    labels = fleet_corpus_trap_labels(fleet_dataset)
    span_sets = {**trap_span_sets(labels), **long_document_span_sets(snapshot)}
    costs = measure_span_set_costs(snapshot, index, span_sets)
    by_label = {cost.label: cost for cost in costs}

    long_costs = [cost for cost in costs if cost.label.startswith("long:")]
    assert len(long_costs) == 12
    for cost in long_costs:
        assert cost.span_count == 1
        assert len(cost.unit_ids) == 1
        assert cost.byte_count <= 600
        assert cost.estimated_tokens == -(-cost.byte_count // 4)
    # Whole long files exceed the 8,192-byte budget; the chunk does not.
    long_bodies = [
        len(document.content)
        for document in snapshot.documents
        if len(document.content) > 8_192
    ]
    assert len(long_bodies) == 12
    assert max(cost.byte_count for cost in long_costs) <= 600 < min(long_bodies)

    for name in (
        "table_header_unit_and",
        "qualifier_adjacent_section",
        "decisive_after_distractors",
        "long_document_budget",
    ):
        assert name in by_label, name
        assert by_label[name].unit_ids
    summary = summarize_span_costs(costs)
    assert summary["set_count"] == len(costs)
    for axis in ("bytes", "estimated_tokens"):
        stats = summary[axis]  # type: ignore[index]
        assert stats["p50"] <= stats["p95"] <= stats["max"]  # type: ignore[index]
    assert summary["bytes"]["max"] <= 600 * 3  # type: ignore[index]


def test_v2_selector_sql_and_v1_snapshot_regression(fleet_dataset, silver_documents) -> None:
    sql = build_snapshot_query_sql(fleet_dataset.batch_id, V2)
    assert "source_batch_id" in sql and "manifest_version" in sql
    from base64 import b64encode

    assert b64encode(fleet_dataset.batch_id.encode()).decode() in sql
    assert b64encode(V2.encode()).decode() in sql

    # A v1-shaped snapshot still verifies under its own selector, and the
    # v2 selector must not silently read v1 rows (or vice versa).
    v1_dataset = generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-a",
            seed=80808,
            scenario_clock_utc=datetime(2030, 4, 15, 14, 20, tzinfo=UTC),
        )
    )
    v1_rows = _silver_documents(v1_dataset)
    v1_plan = build_corpus_plan(v1_dataset.batch_id, "retrieval-corpus-v1", v1_rows)
    files = {document.uri: document.content for document in v1_plan.documents}
    v1_snapshot = read_snapshot(
        SnapshotSelector(v1_dataset.batch_id, "retrieval-corpus-v1"),
        [dict(row.values) for row in v1_plan.manifest_rows],
        files.__getitem__,
    )
    assert v1_snapshot.status == "VERIFIED"
    assert len(v1_snapshot.documents) == len(v1_plan.documents)
    again = read_snapshot(
        SnapshotSelector(v1_dataset.batch_id, "retrieval-corpus-v1"),
        [dict(row.values) for row in v1_plan.manifest_rows],
        files.__getitem__,
    )
    assert again.snapshot_sha256 == v1_snapshot.snapshot_sha256
    with pytest.raises(Exception, match="another batch or revision"):
        read_snapshot(
            SnapshotSelector(v1_dataset.batch_id, V2),
            [dict(row.values) for row in v1_plan.manifest_rows],
            files.__getitem__,
        )
