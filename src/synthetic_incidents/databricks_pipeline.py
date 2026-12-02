"""Databricks adapters for resumable notebook-pipeline progress and stage runs.

``DatabricksPipelineState`` reads the durable project tables that prove a stage
finished; ``NotebookStageRunner`` invokes the sibling stage notebooks with
``dbutils.notebook.run``. No Databricks Job/Workflow is created, and no stage
parameter is invented here: the orchestrator supplies batch, manifest, incident
and cutoff values from one ``PipelineRequest``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from hashlib import sha256
from typing import Protocol

from .bronze import VALID_BATCH_STATUSES
from .corpus import CorpusError, build_corpus_plan
from .corpus_contracts import CorpusStore
from .databricks_gold import DatabricksGoldStore
from .databricks_spark_corpus import DatabricksSparkCorpusStore, VolumeFileSystem
from .databricks_spark_sql import DatabricksSparkSqlExecutor, SparkSession
from .databricks_sql import SqlExecutor
from .gold import GoldDiagnosticReader
from .gold_contracts import (
    DEFAULT_GOLD_TARGET,
    TIMELINE_TABLE,
    GoldError,
    GoldStore,
)
from .gold_sql import build_snapshot_query_sql
from .pipeline_notebook import (
    PipelineRequest,
    PipelineStateError,
    StageName,
)
from .staged_fixture import validate_batch_id

# Statuses that mean Bronze finished for that source. Silver then advances the
# same rows without ever moving them backwards.
_BRONZE_DONE = frozenset(
    {"BRONZE_COMPLETE", "SILVER_COMPLETE", "GOLD_COMPLETE", "PARTIAL"}
)
_SILVER_DONE = frozenset({"SILVER_COMPLETE", "GOLD_COMPLETE", "PARTIAL"})

DEFAULT_STAGE_TIMEOUT_SECONDS = 60 * 60


class DatabricksPipelineState:
    """Derive stage progress from durable tables, never from an exit message."""

    def __init__(
        self,
        executor: SqlExecutor,
        gold_store: GoldStore,
        corpus_store: CorpusStore,
    ) -> None:
        self._executor = executor
        self._gold_store = gold_store
        self._corpus_store = corpus_store

    @classmethod
    def from_notebook(
        cls,
        spark: SparkSession,
        fs: VolumeFileSystem,
    ) -> DatabricksPipelineState:
        executor = DatabricksSparkSqlExecutor(spark)
        return cls(
            executor,
            DatabricksGoldStore(executor),
            DatabricksSparkCorpusStore(spark, fs),
        )

    def completed(self, stage: StageName, request: PipelineRequest) -> bool:
        statuses = self._batch_statuses(request)
        bronze_complete = bool(statuses) and all(
            status in _BRONZE_DONE for status in statuses
        )
        if stage == "bronze":
            return bronze_complete
        silver_complete = bool(statuses) and all(
            status in _SILVER_DONE for status in statuses
        )
        if stage == "silver":
            return silver_complete
        # Gold and corpus have no meaning before Silver; returning False here
        # avoids touching tables that a fresh run has not created yet.
        if not silver_complete:
            return False
        if stage == "gold":
            return self._gold_completed(request)
        return self._corpus_completed(request)

    def _batch_statuses(self, request: PipelineRequest) -> tuple[str, ...]:
        # The batch ID is re-validated at the SQL boundary: its fixed pattern
        # contains only lowercase hex, so it cannot terminate the literal.
        batch_id = validate_batch_id(request.batch_id)
        rows = self._executor.query(
            "SELECT source_name, status "
            "FROM ai_incident_commander.bronze_layer.ingest_batch "
            f"WHERE batch_id = '{batch_id}' "
            "ORDER BY source_name"
        )
        statuses: list[str] = []
        for row in rows:
            status = row.get("status")
            if not isinstance(status, str) or status not in VALID_BATCH_STATUSES:
                raise PipelineStateError(
                    "The Bronze batch manifest contains an unknown status; "
                    "inspect the table instead of rerunning blindly",
                    request=request,
                )
            if status == "FAILED":
                raise PipelineStateError(
                    "The Bronze batch manifest records a failed batch; "
                    "inspect the stage output instead of rerunning blindly",
                    request=request,
                )
            statuses.append(status)
        return tuple(statuses)

    def _gold_completed(self, request: PipelineRequest) -> bool:
        try:
            inspection = self._gold_store.inspect(DEFAULT_GOLD_TARGET)
        except GoldError as error:
            raise PipelineStateError(
                f"Gold target guard failed: {error}", request=request
            ) from error
        if TIMELINE_TABLE not in {table.name for table in inspection.tables}:
            return False

        # Distinguish "this snapshot does not exist yet" from "an immutable
        # snapshot conflicts": the reader alone cannot tell them apart because
        # it compares the expected Silver context with the stored rows.
        stored = self._executor.query(
            build_snapshot_query_sql(
                request.incident_id,
                request.diagnostic_cutoff_utc,
                DEFAULT_GOLD_TARGET,
            )
            + " LIMIT 1"
        )
        if not stored:
            return False
        try:
            GoldDiagnosticReader(self._gold_store).query(
                request.incident_id,
                request.diagnostic_cutoff_utc,
                window_start_utc=request.window_start_utc,
                window_end_utc=request.window_end_utc,
            )
        except GoldError as error:
            raise PipelineStateError(
                "The published Gold snapshot could not be verified for this "
                "incident/cutoff/window; immutable snapshots are not rewritten "
                f"by a rerun ({error})",
                request=request,
            ) from error
        return True

    def _corpus_completed(self, request: PipelineRequest) -> bool:
        try:
            inspection = self._corpus_store.inspect()
        except CorpusError as error:
            raise PipelineStateError(
                f"Corpus target guard failed: {error}", request=request
            ) from error
        if inspection.manifest_table is None:
            return False
        try:
            documents = self._corpus_store.load_documents(request.batch_id)
            plan = build_corpus_plan(
                request.batch_id, request.manifest_version, documents
            )
            self._corpus_store.verify_manifest(plan)
            for document in plan.documents:
                actual = self._corpus_store.read_document(document.uri)
                if sha256(actual).hexdigest() != document.content_sha256:
                    return False
        except CorpusError:
            # A missing or conflicting manifest/file is not a verified stage.
            # Re-running corpus makes its own read-only preflight decide whether
            # the state can be completed or must stop on a conflict.
            return False
        return True


class NotebookRunner(Protocol):
    """The ``dbutils.notebook.run`` signature used by the stage runner."""

    def run(
        self,
        path: str,
        timeout_seconds: int,
        arguments: Mapping[str, str],
    ) -> str: ...


class NotebookDbutils(Protocol):
    """The ``dbutils`` surface needed to invoke child notebooks."""

    notebook: NotebookRunner


class NotebookStageRunner:
    """Run one sibling stage notebook and parse its JSON exit value."""

    def __init__(
        self,
        dbutils: NotebookDbutils,
        *,
        timeout_seconds: int = DEFAULT_STAGE_TIMEOUT_SECONDS,
        project_src_path: str = "",
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("stage timeout must be positive")
        self._dbutils = dbutils
        self._timeout_seconds = timeout_seconds
        self._project_src_path = project_src_path.strip()

    def run(
        self,
        stage: StageName,
        notebook: str,
        arguments: Mapping[str, str],
    ) -> Mapping[str, object]:
        stage_arguments = dict(arguments)
        if self._project_src_path:
            # Every child resolves the synced package the same way; the path is
            # runtime configuration, never a data or evaluator input.
            stage_arguments["project_src_path"] = self._project_src_path
        raw = self._dbutils.notebook.run(
            f"./{notebook}", self._timeout_seconds, stage_arguments
        )
        if not isinstance(raw, str) or not raw.strip():
            raise RuntimeError("stage notebook returned no JSON result")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise RuntimeError("stage notebook returned invalid JSON") from error
        if not isinstance(payload, dict):
            raise RuntimeError("stage notebook result is not a JSON object")
        return payload
