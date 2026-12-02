from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace

import pytest

from synthetic_incidents.bronze import TableMetadata
from synthetic_incidents.corpus import CorpusConflictError, CorpusError, CorpusGuardError
from synthetic_incidents.corpus_contracts import CorpusInspection
from synthetic_incidents.databricks_pipeline import (
    DatabricksPipelineState,
    NotebookStageRunner,
)
from synthetic_incidents.gold_contracts import GoldConflictError, GoldInspection
from synthetic_incidents.pipeline_notebook import PipelineRequest, PipelineStateError

BATCH_ID = "batch-000000000000000000000000"
INCIDENT_ID = "incident-test"
CUTOFF = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)


def _request() -> PipelineRequest:
    return PipelineRequest(
        batch_id=BATCH_ID,
        incident_id=INCIDENT_ID,
        diagnostic_cutoff_utc=CUTOFF,
        manifest_version="retrieval-v1",
    )


class FakeExecutor:
    """Answer the two pipeline reads: batch status and Gold snapshot existence."""

    def __init__(
        self,
        statuses: tuple[str, ...] = (),
        *,
        snapshot_rows: tuple[Mapping[str, object], ...] = (),
    ) -> None:
        self.statuses = statuses
        self.snapshot_rows = snapshot_rows
        self.statements: list[str] = []

    def query(self, statement: str) -> list[dict[str, object]]:
        self.statements.append(statement)
        if "bronze_layer.ingest_batch" in statement:
            return [
                {"source_name": f"source_{index}", "status": status}
                for index, status in enumerate(self.statuses)
            ]
        if "gold_layer.incident_timeline" in statement:
            return [dict(row) for row in self.snapshot_rows]
        raise AssertionError(f"unexpected statement: {statement}")

    def execute(self, statement: str) -> None:
        raise AssertionError("pipeline state must be read-only")


class UnusedStore:
    """Fail loudly if a probe touches Gold/corpus before Silver is complete."""

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"unexpected store access: {name}")


def _table(name: str) -> TableMetadata:
    return TableMetadata(
        name=name,
        table_type="MANAGED",
        data_source_format="DELTA",
        owner="notebook-user",
        comment="owner-marker",
        columns=(),
    )


class FakeGoldStore:
    def __init__(self, *, has_timeline: bool = True, conflict: bool = False) -> None:
        self.has_timeline = has_timeline
        self.conflict = conflict
        self.inspect_calls = 0

    def inspect(self, target: object) -> GoldInspection:
        self.inspect_calls += 1
        tables = (_table("incident_timeline"),) if self.has_timeline else ()
        return GoldInspection("notebook-user", True, tables)

    def load_context_rows(self, *args: object, **kwargs: object) -> tuple[object, ...]:
        if self.conflict:
            raise GoldConflictError("snapshot conflicts with current Silver")
        raise AssertionError("unexpected Gold context read")


class FakeCorpusStore:
    def __init__(
        self,
        *,
        manifest_table: TableMetadata | None = None,
        content: bytes = b"published runbook",
        inspect_error: Exception | None = None,
        load_error: Exception | None = None,
        verify_error: Exception | None = None,
    ) -> None:
        self.manifest_table = manifest_table
        self.content = content
        self.inspect_error = inspect_error
        self.load_error = load_error
        self.verify_error = verify_error
        self.verified = 0
        self.reads: list[str] = []

    def inspect(self) -> CorpusInspection:
        if self.inspect_error is not None:
            raise self.inspect_error
        return CorpusInspection("notebook-user", None, self.manifest_table)

    def load_documents(self, batch_id: str) -> tuple[object, ...]:
        if self.load_error is not None:
            raise self.load_error
        return ()

    def verify_manifest(self, plan: object) -> None:
        if self.verify_error is not None:
            raise self.verify_error
        self.verified += 1

    def read_document(self, uri: str) -> bytes:
        self.reads.append(uri)
        return self.content


def _manifest_table() -> TableMetadata:
    return _table("retrieval_document_manifest")


def _state(
    statuses: tuple[str, ...],
    *,
    gold_store: object | None = None,
    corpus_store: object | None = None,
    snapshot_rows: tuple[Mapping[str, object], ...] = (),
) -> DatabricksPipelineState:
    return DatabricksPipelineState(
        FakeExecutor(statuses, snapshot_rows=snapshot_rows),
        gold_store if gold_store is not None else UnusedStore(),
        corpus_store if corpus_store is not None else UnusedStore(),
    )


def test_missing_batch_manifest_is_not_complete() -> None:
    state = _state(())

    assert not state.completed("bronze", _request())
    assert not state.completed("silver", _request())


def test_batch_status_advances_bronze_then_silver() -> None:
    executor = FakeExecutor(("STARTED",))
    state = DatabricksPipelineState(executor, UnusedStore(), UnusedStore())

    assert not state.completed("bronze", _request())
    assert not state.completed("silver", _request())

    executor.statuses = ("BRONZE_COMPLETE",)
    assert state.completed("bronze", _request())
    assert not state.completed("silver", _request())

    executor.statuses = ("SILVER_COMPLETE", "PARTIAL")
    assert state.completed("bronze", _request())
    assert state.completed("silver", _request())


def test_failed_or_unknown_status_stops_the_resume() -> None:
    failed = _state(("FAILED",))
    unknown = _state(("UNEXPECTED",))

    with pytest.raises(PipelineStateError, match="failed batch"):
        failed.completed("bronze", _request())
    with pytest.raises(PipelineStateError, match="unknown status"):
        unknown.completed("bronze", _request())


def test_gold_lookup_is_skipped_until_silver_completes() -> None:
    state = _state(("BRONZE_COMPLETE",), gold_store=UnusedStore(), corpus_store=UnusedStore())

    assert not state.completed("gold", _request())
    assert not state.completed("corpus", _request())


def test_gold_snapshot_is_incomplete_until_rows_exist() -> None:
    gold = FakeGoldStore(has_timeline=True)
    state = _state(("SILVER_COMPLETE",), gold_store=gold)

    assert not state.completed("gold", _request())
    assert gold.inspect_calls == 1


def test_gold_missing_table_is_incomplete_without_reading_it() -> None:
    gold = FakeGoldStore(has_timeline=False)
    state = _state(
        ("SILVER_COMPLETE",),
        gold_store=gold,
        snapshot_rows=({"incident_id": INCIDENT_ID},),
    )

    assert not state.completed("gold", _request())


def test_gold_existing_snapshot_conflict_stops_instead_of_rewriting() -> None:
    gold = FakeGoldStore(has_timeline=True, conflict=True)
    state = _state(
        ("SILVER_COMPLETE",),
        gold_store=gold,
        snapshot_rows=({"incident_id": INCIDENT_ID},),
    )

    with pytest.raises(PipelineStateError, match="immutable snapshots"):
        state.completed("gold", _request())


def test_corpus_missing_manifest_table_is_not_complete() -> None:
    store = FakeCorpusStore(manifest_table=None)
    state = _state(("SILVER_COMPLETE",), corpus_store=store)

    assert not state.completed("corpus", _request())


def test_corpus_guard_failure_stops_the_resume() -> None:
    store = FakeCorpusStore(
        manifest_table=_manifest_table(),
        inspect_error=CorpusGuardError("Volume is missing"),
    )
    state = _state(("SILVER_COMPLETE",), corpus_store=store)

    with pytest.raises(PipelineStateError, match="Corpus target guard"):
        state.completed("corpus", _request())


def test_corpus_unreadable_plan_is_not_complete() -> None:
    store = FakeCorpusStore(
        manifest_table=_manifest_table(),
        load_error=CorpusError("no allowlisted documents"),
    )
    state = _state(("SILVER_COMPLETE",), corpus_store=store)

    assert not state.completed("corpus", _request())


def test_corpus_completion_requires_manifest_and_exact_file_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    content = b"published runbook"
    digest = sha256(content).hexdigest()
    uri = f"/Volumes/ai_incident_commander/bronze_layer/incident_corpus/doc-{digest}.md"
    plan = SimpleNamespace(
        documents=(SimpleNamespace(uri=uri, content_sha256=digest),)
    )
    monkeypatch.setattr(
        "synthetic_incidents.databricks_pipeline.build_corpus_plan",
        lambda *args: plan,
    )
    store = FakeCorpusStore(manifest_table=_manifest_table(), content=content)
    state = _state(("SILVER_COMPLETE",), corpus_store=store)

    assert state.completed("corpus", _request())
    assert store.verified == 1
    assert store.reads == [uri]

    store.content = b"tampered"
    assert not state.completed("corpus", _request())


def test_corpus_manifest_conflict_is_not_a_verified_stage(monkeypatch: pytest.MonkeyPatch) -> None:
    plan = SimpleNamespace(documents=())
    monkeypatch.setattr(
        "synthetic_incidents.databricks_pipeline.build_corpus_plan",
        lambda *args: plan,
    )
    store = FakeCorpusStore(
        manifest_table=_manifest_table(),
        verify_error=CorpusConflictError("different metadata"),
    )
    state = _state(("SILVER_COMPLETE",), corpus_store=store)

    assert not state.completed("corpus", _request())


class FakeNotebook:
    def __init__(self, result: str) -> None:
        self.result = result
        self.calls: list[tuple[str, int, dict[str, str]]] = []

    def run(
        self,
        path: str,
        timeout_seconds: int,
        arguments: Mapping[str, str],
    ) -> str:
        self.calls.append((path, timeout_seconds, dict(arguments)))
        return self.result


class FakeDbutils:
    def __init__(self, result: str) -> None:
        self.notebook = FakeNotebook(result)


def test_notebook_stage_runner_passes_shared_arguments_and_project_path() -> None:
    dbutils = FakeDbutils(json.dumps({"status": "BRONZE_COMPLETE"}))
    runner = NotebookStageRunner(
        dbutils,
        timeout_seconds=120,
        project_src_path="repo/src",
    )

    payload = runner.run("bronze", "bronze_ingest", {"batch_id": BATCH_ID})

    assert payload == {"status": "BRONZE_COMPLETE"}
    assert dbutils.notebook.calls == [
        (
            "./bronze_ingest",
            120,
            {"batch_id": BATCH_ID, "project_src_path": "repo/src"},
        )
    ]


@pytest.mark.parametrize("result", ["", "not json", "[1, 2]"])
def test_notebook_stage_runner_rejects_missing_or_non_object_results(result: str) -> None:
    runner = NotebookStageRunner(FakeDbutils(result))

    with pytest.raises(RuntimeError):
        runner.run("silver", "silver_normalize", {"batch_id": BATCH_ID})
