from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
import subprocess
from types import SimpleNamespace

import pytest

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.bronze import ColumnMetadata, TableMetadata
from synthetic_incidents.cli import main
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.corpus import (
    CorpusConflictError,
    CorpusGuardError,
    CorpusPublisher,
    build_corpus_plan,
    validate_corpus_inspection,
)
from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_COMMENT,
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    RETRIEVAL_DOCUMENT_KINDS,
    CorpusInspection,
    CorpusManifestRow,
    CorpusPlan,
    CorpusPublishResult,
    CorpusVolumeMetadata,
)
from synthetic_incidents.corpus_sql import (
    GOLD_MANIFEST_FQN,
    build_create_manifest_sql,
    build_invalid_manifest_query_sql,
    build_merge_manifest_sql,
)
from synthetic_incidents.databricks_corpus import DatabricksCorpusStore, DatabricksVolumeClient
from synthetic_incidents.gold_contracts import GoldColumn
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow, SilverRow

SCENARIO_CLOCK = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)
INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
CURRENT_USER = "workspace-user"


def _dataset_and_silver_documents() -> tuple[SyntheticDataset, tuple[SilverRow, ...]]:
    dataset = generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-a",
            seed=80808,
            scenario_clock_utc=SCENARIO_CLOCK,
        )
    )
    counts = Counter(record.source_name for record in dataset.records)
    source_rows = []
    for record in dataset.records:
        payload_json = canonical_json(record.payload)
        source_rows.append(
            BronzeSourceRow(
                batch_id=dataset.batch_id,
                source_name=record.source_name,
                source_record_id=record.source_record_id,
                source_version=record.source_version,
                payload_json=payload_json,
                payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
                ingested_at_utc=INGESTED_AT,
                contract_version=CONTRACT_VERSION,
                generator_version=GENERATOR_VERSION,
                seed=dataset.config.seed,
                received_count=counts[record.source_name],
                batch_status="BRONZE_COMPLETE",
            )
        )
    silver = build_silver_plan(dataset.batch_id, tuple(source_rows))
    documents = tuple(row for row in silver.normalized_rows if row.table_name == "document_version")
    return dataset, documents


def _volume(*, volume_type: str = "MANAGED", owner: str = CURRENT_USER) -> CorpusVolumeMetadata:
    return CorpusVolumeMetadata(
        "ai_incident_commander",
        "bronze_layer",
        "incident_corpus",
        volume_type,
        owner,
        CORPUS_VOLUME_COMMENT,
    )


def _manifest_table(*, owner: str = CURRENT_USER, comment: str | None = None) -> TableMetadata:
    columns = tuple(
        ColumnMetadata(column.name, column.data_type, column.nullable)
        for column in GOLD_MANIFEST_SPEC.columns
    )
    return TableMetadata(
        GOLD_MANIFEST_SPEC.name,
        "MANAGED",
        "DELTA",
        owner,
        GOLD_MANIFEST_SPEC.owner_comment if comment is None else comment,
        columns,
    )


class MemoryCorpusStore:
    def __init__(
        self,
        rows: tuple[SilverRow, ...],
        *,
        volume: CorpusVolumeMetadata | None = None,
        manifest_table: TableMetadata | None = None,
        existing_rows: tuple[CorpusManifestRow, ...] = (),
        existing_files: dict[str, bytes] | None = None,
    ) -> None:
        self.rows = rows
        self.inspection = CorpusInspection(CURRENT_USER, volume, manifest_table)
        self.files = {} if existing_files is None else dict(existing_files)
        self.manifest = {row.key: dict(row.values) for row in existing_rows}
        self.write_count = 0
        self.write_attempts = 0
        self.manifest_create_count = 0
        self.manifest_merge_count = 0

    def inspect(self) -> CorpusInspection:
        return self.inspection

    def load_documents(self, batch_id: str) -> tuple[SilverRow, ...]:
        return self.rows

    def preflight_manifest(self, plan: CorpusPlan, inspection: CorpusInspection) -> None:
        allowed = RETRIEVAL_DOCUMENT_KINDS
        for values in self.manifest.values():
            if (
                values["document_kind"] not in allowed
                or values["source_name"] != "document_version"
                or not str(values["uri"]).startswith(f"{CORPUS_VOLUME_URI}/")
            ):
                raise CorpusGuardError("Existing manifest contains a forbidden retrieval row")
        expected = {row.key: row.values for row in plan.manifest_rows}
        for key, values in self.manifest.items():
            if key in expected and values != expected[key]:
                raise CorpusConflictError("Existing manifest row conflicts with the new version")

    def ensure_volume(self, inspection: CorpusInspection) -> CorpusVolumeMetadata:
        volume = inspection.volume or _volume()
        self.inspection = replace(self.inspection, volume=volume)
        return volume

    def write_document(self, uri: str, content: bytes) -> None:
        self.write_attempts += 1
        existing = self.files.get(uri)
        if existing is not None:
            if existing != content:
                raise CorpusConflictError("Existing immutable file has different content")
            return
        self.files[uri] = content
        self.write_count += 1

    def read_document(self, uri: str) -> bytes:
        return self.files[uri]

    def create_manifest_if_missing(self, inspection: CorpusInspection) -> None:
        if inspection.manifest_table is None:
            self.manifest_create_count += 1
            self.inspection = replace(self.inspection, manifest_table=_manifest_table())

    def merge_manifest(self, plan: CorpusPlan) -> None:
        self.manifest_merge_count += 1
        for row in plan.manifest_rows:
            existing = self.manifest.get(row.key)
            if existing is not None and existing != row.values:
                raise CorpusConflictError("Existing manifest row changed")
            self.manifest.setdefault(row.key, dict(row.values))

    def verify_manifest(self, plan: CorpusPlan) -> None:
        expected = {row.key: row.values for row in plan.manifest_rows}
        actual = {key: values for key, values in self.manifest.items() if key in expected}
        if actual != expected:
            raise CorpusConflictError("Manifest read-back differs from plan")


def test_corpus_plan_keeps_old_and_new_versions_with_source_and_content_hashes() -> None:
    dataset, documents = _dataset_and_silver_documents()
    plan = build_corpus_plan(dataset.batch_id, "manifest-v1", documents)

    assert len(plan.documents) == 5
    assert {row.values["document_kind"] for row in plan.manifest_rows} == RETRIEVAL_DOCUMENT_KINDS
    assert all(row.values["source_name"] == "document_version" for row in plan.manifest_rows)
    assert all(row.values["source_record_id"] for row in plan.manifest_rows)
    assert all(row.values["source_batch_id"] == dataset.batch_id for row in plan.manifest_rows)
    source_records = {
        record.source_record_id: record
        for record in dataset.records
        if record.source_name == "document_version"
    }
    for row in plan.manifest_rows:
        source = source_records[str(row.values["source_record_id"])]
        assert row.values["payload_sha256"] == source.payload_sha256
        assert row.values["content_sha256"] == source.payload["body_sha256"]

    checkout_versions = [
        document
        for document in plan.documents
        if document.manifest_row.values["document_id"]
        == next(
            row.values["document_id"]
            for row in documents
            if row.values["title"] == "Checkout operations runbook"
        )
    ]
    assert {document.manifest_row.values["document_version"] for document in checkout_versions} == {1, 2}
    assert len({document.uri for document in checkout_versions}) == 2
    for document in plan.documents:
        row = document.manifest_row.values
        assert sha256(document.content).hexdigest() == row["content_sha256"]
        assert document.uri == row["uri"]
        assert document.uri.startswith(f"{CORPUS_VOLUME_URI}/")


def test_corpus_plan_rejects_non_allowlisted_kinds_and_evaluator_fields() -> None:
    dataset, documents = _dataset_and_silver_documents()
    unsupported = dict(documents[0].values)
    unsupported["document_kind"] = "EVALUATOR"
    with pytest.raises(CorpusGuardError, match="allowlist"):
        build_corpus_plan(dataset.batch_id, "manifest-v1", (replace(documents[0], values=unsupported),))

    leaked = dict(documents[0].values)
    leaked["expected_answer"] = "not for retrieval"
    with pytest.raises(CorpusGuardError, match="outside its fixed contract"):
        build_corpus_plan(dataset.batch_id, "manifest-v1", (replace(documents[0], values=leaked),))


def test_corpus_publisher_retry_preserves_prior_files_and_manifest_rows() -> None:
    dataset, documents = _dataset_and_silver_documents()
    first_plan = build_corpus_plan(dataset.batch_id, "manifest-v1", documents)
    older_values = dict(first_plan.manifest_rows[0].values)
    older_values["manifest_version"] = "manifest-old"
    older_row = CorpusManifestRow(older_values)
    previous_uri = str(older_values["uri"])
    store = MemoryCorpusStore(
        documents,
        volume=_volume(),
        manifest_table=_manifest_table(),
        existing_rows=(older_row,),
        existing_files={previous_uri: first_plan.documents[0].content},
    )
    prior_file_snapshot = dict(store.files)
    prior_manifest_snapshot = {key: dict(values) for key, values in store.manifest.items()}
    publisher = CorpusPublisher(store)

    first = publisher.publish(dataset.batch_id, "manifest-v1")
    first_files = dict(store.files)
    first_manifest = {key: dict(values) for key, values in store.manifest.items()}
    second = publisher.publish(dataset.batch_id, "manifest-v1")

    assert first.document_count == second.document_count == 5
    assert store.write_count == 4
    assert store.write_attempts == 10
    assert prior_file_snapshot[previous_uri] == store.files[previous_uri]
    assert prior_manifest_snapshot.keys() <= store.manifest.keys()
    assert store.files == first_files
    assert store.manifest == first_manifest
    assert store.manifest_create_count == 0
    assert store.manifest_merge_count == 2


def test_corpus_publisher_refuses_preexisting_unowned_resource_before_writes() -> None:
    dataset, documents = _dataset_and_silver_documents()
    store = MemoryCorpusStore(documents, volume=_volume(volume_type="EXTERNAL"))

    with pytest.raises(CorpusGuardError, match="managed"):
        CorpusPublisher(store).publish(dataset.batch_id, "manifest-v1")

    assert store.files == {}
    assert store.manifest == {}
    assert store.manifest_merge_count == 0


def test_corpus_publisher_refuses_conflicting_manifest_without_changing_files() -> None:
    dataset, documents = _dataset_and_silver_documents()
    plan = build_corpus_plan(dataset.batch_id, "manifest-v1", documents)
    conflicting_values = dict(plan.manifest_rows[0].values)
    conflicting_values["content_sha256"] = "0" * 64
    conflicting = CorpusManifestRow(conflicting_values)
    store = MemoryCorpusStore(
        documents,
        volume=_volume(),
        manifest_table=_manifest_table(),
        existing_rows=(conflicting,),
    )

    with pytest.raises(CorpusConflictError, match="conflicts"):
        CorpusPublisher(store).publish(dataset.batch_id, "manifest-v1")

    assert store.files == {}
    assert store.manifest[conflicting.key]["content_sha256"] == "0" * 64
    assert store.manifest_merge_count == 0


def test_manifest_guard_rejects_wrong_owner_or_schema() -> None:
    bad_owner = _manifest_table(owner="somebody-else")
    with pytest.raises(CorpusGuardError, match="not owned"):
        validate_corpus_inspection(CorpusInspection(CURRENT_USER, None, bad_owner))

    bad_columns = replace(_manifest_table(), columns=(GoldColumn("unexpected", "STRING"),))
    with pytest.raises(CorpusGuardError, match="does not match"):
        validate_corpus_inspection(CorpusInspection(CURRENT_USER, None, bad_columns))


def test_volume_upload_is_non_overwriting_and_rejects_out_of_scope_uri(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected = b"immutable synthetic runbook"
    commands: list[list[str]] = []

    def fake_run(
        command: list[str],
        **kwargs: object,
    ) -> subprocess.CompletedProcess[bytes]:
        commands.append(list(command))
        if "cp" in command:
            return subprocess.CompletedProcess(command, 1, b"", b"destination already exists")
        return subprocess.CompletedProcess(command, 0, expected, b"")

    monkeypatch.setattr("synthetic_incidents.databricks_corpus.subprocess.run", fake_run)
    client = DatabricksVolumeClient("test-profile")
    uri = f"{CORPUS_VOLUME_URI}/document-abc-v1-s1-{'a' * 64}.md"

    client.write_file(uri, expected)

    copy_command = next(command for command in commands if "cp" in command)
    assert "--overwrite=false" in copy_command
    assert f"dbfs:{uri}" in copy_command
    assert any("cat" in command for command in commands)
    assert all("rm" not in command for command in commands)

    commands.clear()
    with pytest.raises(CorpusGuardError, match="outside"):
        client.write_file("/Volumes/other/default/elsewhere.md", expected)
    assert commands == []


def test_manifest_sql_uses_fixed_gold_target_and_insert_only_merge() -> None:
    dataset, documents = _dataset_and_silver_documents()
    plan = build_corpus_plan(dataset.batch_id, "manifest-v1", documents)
    create_sql = build_create_manifest_sql()
    merge_sql = build_merge_manifest_sql(plan)
    invalid_sql = build_invalid_manifest_query_sql()

    assert GOLD_MANIFEST_FQN in create_sql and GOLD_MANIFEST_FQN in merge_sql
    assert "USING DELTA" in create_sql and GOLD_MANIFEST_SPEC.owner_comment in create_sql
    assert "WHEN NOT MATCHED THEN INSERT" in merge_sql
    assert "WHEN MATCHED" not in merge_sql and "UPDATE" not in merge_sql
    assert "DROP" not in merge_sql and "REPLACE" not in merge_sql
    assert "document_kind NOT IN" in invalid_sql
    assert "source_name" in invalid_sql and "startswith(uri" in invalid_sql


def test_corpus_store_reads_only_selected_bronze_documents_and_matching_silver_rows() -> None:
    dataset, documents = _dataset_and_silver_documents()
    records = [record for record in dataset.records if record.source_name == "document_version"]
    bronze_rows = [
        {
            "source_record_id": record.source_record_id,
            "source_version": record.source_version,
            "payload_sha256": record.payload_sha256,
        }
        for record in records
    ]

    class Executor:
        def __init__(self) -> None:
            self.statements: list[str] = []

        def query(self, statement: str) -> list[dict[str, object]]:
            self.statements.append(statement)
            if ".bronze_layer.ingest_batch" in statement:
                return [{"status": "SILVER_COMPLETE"}]
            if ".bronze_layer.source_record" in statement and "SELECT source_record_id" in statement:
                return bronze_rows
            if ".silver_layer.document_version" in statement:
                return [dict(row.values) for row in documents]
            raise AssertionError(f"Unexpected source read: {statement}")

    executor = Executor()
    rows = DatabricksCorpusStore(executor, "test-profile").load_documents(dataset.batch_id)

    assert len(rows) == len(records) == 5
    assert all(row.table_name == "document_version" for row in rows)
    assert any("bronze.batch_id" in statement for statement in executor.statements)
    assert any(".bronze_layer.ingest_batch" in statement for statement in executor.statements)
    assert any(".bronze_layer.source_record" in statement for statement in executor.statements)
    assert any(".silver_layer.document_version" in statement for statement in executor.statements)
    assert all("*" not in statement for statement in executor.statements)


def test_publish_corpus_cli_dispatches_explicit_profile_warehouse_and_manifest(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: dict[str, object] = {}

    class Executor:
        def __init__(self, profile: str, warehouse_id: str) -> None:
            calls["executor"] = (profile, warehouse_id)

    class Store:
        def __init__(self, executor: Executor, profile: str) -> None:
            calls["store"] = (executor, profile)

    class Publisher:
        def __init__(self, store: Store) -> None:
            calls["publisher"] = store

        def publish(self, batch_id: str, manifest_version: str) -> CorpusPublishResult:
            calls["publish"] = (batch_id, manifest_version)
            return CorpusPublishResult(batch_id, manifest_version, 5, CORPUS_VOLUME_URI)

    monkeypatch.setattr("synthetic_incidents.cli.DatabricksCliSqlExecutor", Executor)
    monkeypatch.setattr("synthetic_incidents.cli.DatabricksCorpusStore", Store)
    monkeypatch.setattr("synthetic_incidents.cli.CorpusPublisher", Publisher)

    result = main(
        [
            "publish-corpus",
            "--profile",
            "AI-Incident-Commander",
            "--warehouse-id",
            "warehouse-test",
            "--batch-id",
            "batch-test",
            "--manifest-version",
            "manifest-v1",
        ]
    )

    assert result == 0
    assert calls["executor"] == ("AI-Incident-Commander", "warehouse-test")
    assert calls["publish"] == ("batch-test", "manifest-v1")
    assert "5 allowlisted documents" in capsys.readouterr().out


def test_ingest_bronze_cli_keeps_its_existing_explicit_workspace_caller(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: dict[str, object] = {}

    class Executor:
        def __init__(self, profile: str, warehouse_id: str) -> None:
            calls["executor"] = (profile, warehouse_id)

    class Store:
        def __init__(self, executor: Executor) -> None:
            calls["store"] = executor

    class Ingestor:
        def __init__(self, store: Store) -> None:
            calls["ingestor"] = store

        def ingest(self, dataset: SyntheticDataset) -> SimpleNamespace:
            calls["batch_id"] = dataset.batch_id
            return SimpleNamespace(
                batch_id=dataset.batch_id,
                record_count=len(dataset.records),
                source_count=11,
            )

    monkeypatch.setattr("synthetic_incidents.cli.DatabricksCliSqlExecutor", Executor)
    monkeypatch.setattr("synthetic_incidents.cli.DatabricksBronzeStore", Store)
    monkeypatch.setattr("synthetic_incidents.cli.BronzeIngestor", Ingestor)

    result = main(
        [
            "ingest-bronze",
            "--profile",
            "AI-Incident-Commander",
            "--warehouse-id",
            "warehouse-test",
            "--scenario",
            "walkthrough-a",
            "--seed",
            "80808",
            "--scenario-clock-utc",
            "2030-04-15T14:20:00Z",
        ]
    )

    assert result == 0
    assert calls["executor"] == ("AI-Incident-Commander", "warehouse-test")
    expected_batch_id = generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-a",
            seed=80808,
            scenario_clock_utc=SCENARIO_CLOCK,
            traffic_scale=1.0,
        )
    ).batch_id
    assert calls["batch_id"] == expected_batch_id
    assert "265 source records" in capsys.readouterr().out


def test_publish_gold_cli_keeps_its_existing_explicit_workspace_caller(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: dict[str, object] = {}
    cutoff = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)

    class Executor:
        def __init__(self, profile: str, warehouse_id: str) -> None:
            calls["executor"] = (profile, warehouse_id)

    class Store:
        def __init__(self, executor: Executor) -> None:
            calls["store"] = executor

    class Publisher:
        def __init__(self, store: Store) -> None:
            calls["publisher"] = store

        def publish(
            self,
            incident_id: str,
            diagnostic_cutoff_utc: datetime,
            **kwargs: object,
        ) -> SimpleNamespace:
            calls["publish"] = (incident_id, diagnostic_cutoff_utc)
            return SimpleNamespace(
                incident_id=incident_id,
                diagnostic_cutoff_utc=diagnostic_cutoff_utc,
                timeline_count=1,
                window_start_utc=diagnostic_cutoff_utc,
                window_end_utc=diagnostic_cutoff_utc,
                scope_service_ids=("checkout-api",),
                evidence_counts={"METRIC": 1},
                missing_telemetry=(),
            )

    monkeypatch.setattr("synthetic_incidents.cli.DatabricksCliSqlExecutor", Executor)
    monkeypatch.setattr("synthetic_incidents.cli.DatabricksGoldStore", Store)
    monkeypatch.setattr("synthetic_incidents.cli.GoldPublisher", Publisher)

    result = main(
        [
            "publish-gold",
            "--profile",
            "AI-Incident-Commander",
            "--warehouse-id",
            "warehouse-test",
            "--incident-id",
            "incident-test",
            "--diagnostic-cutoff-utc",
            cutoff.isoformat(),
        ]
    )

    assert result == 0
    assert calls["executor"] == ("AI-Incident-Commander", "warehouse-test")
    assert calls["publish"] == ("incident-test", cutoff)
    assert "1 evidence rows" in capsys.readouterr().out
