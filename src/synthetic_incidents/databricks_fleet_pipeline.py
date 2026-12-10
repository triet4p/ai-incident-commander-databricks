"""Databricks adapters for the fleet structured pipeline.

``DatabricksFleetProbe`` reads durable state from the project tables (batch
manifests, quarantine rows, Gold snapshots, the retrieval manifest/Volume
snapshot and Gold context selection); ``DatabricksFleetRunner`` executes
the guarded stages: the existing Bronze and Silver child notebooks for
whole batches, the corpus publication notebook for the v2 corpus, the
Bronze replay/correction functions for deliveries, and ``GoldPublisher``
in a per-cutoff loop. Neither side invents progress from a notebook exit
message: the orchestrator re-reads the probe after every executed step.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime

from .bronze import DEFAULT_BRONZE_TARGET
from .bronze_notebook import ingest_bronze_notebook
from .bronze_records import integer_value, optional_string
from .databricks_bronze import DatabricksBronzeNotebookStore
from .databricks_retrieval_snapshot import DatabricksSnapshotReader, VolumeHeadReader
from .databricks_gold import DatabricksGoldStore
from .databricks_pipeline import NotebookStageRunner
from .databricks_spark_sql import DatabricksSparkSqlExecutor, SparkSession
from .databricks_sql import SqlExecutor
from .fleet_ledger import GoldSnapshotState, gold_snapshot_sha256
from .fleet_pipeline import (
    BatchSourceState,
    FleetPipelineError,
    CorpusPublishOutcome,
    GoldPublishOutcome,
    QuarantineBreakdown,
    correction_dataset,
    designed_quarantine_expectation,
)
from .fleet_replay import ReplayOutcome, ingest_replay_deliveries
from .fleet_telemetry import fleet_replay_deliveries
from .gold import GoldDiagnosticReader, GoldPublisher, visible_source_version
from .gold_contracts import DEFAULT_GOLD_TARGET, TIMELINE_TABLE, GoldError
from .gold_sql import build_snapshot_query_sql
from .models import SyntheticDataset
from .silver_contracts import DEFAULT_SILVER_TARGET, QUARANTINE_TABLE
from .retrieval_snapshot import SnapshotError, SnapshotSelector, VerifiedSnapshot
from .staged_fixture import validate_batch_id


class DatabricksFleetProbe:
    """Derive fleet stage progress and Gold read-backs from durable tables."""

    def __init__(
        self,
        executor: SqlExecutor,
        gold_store: DatabricksGoldStore,
        snapshot_reader: DatabricksSnapshotReader | None = None,
        batch_id: str | None = None,
    ) -> None:
        self._executor = executor
        self._gold_store = gold_store
        self._snapshot_reader = snapshot_reader
        self._batch_id = validate_batch_id(batch_id) if batch_id is not None else None

    @classmethod
    def from_notebook(
        cls,
        spark: SparkSession,
        executor: SqlExecutor | None = None,
        fs: VolumeHeadReader | None = None,
        batch_id: str | None = None,
    ) -> DatabricksFleetProbe:
        resolved = executor if executor is not None else DatabricksSparkSqlExecutor(spark)
        reader = DatabricksSnapshotReader(spark, fs) if fs is not None else None
        return cls(resolved, DatabricksGoldStore(resolved), reader, batch_id)

    def batch_state(self, batch_id: str) -> tuple[BatchSourceState, ...]:
        # Re-validated at the SQL boundary: the fixed pattern is lowercase hex
        # only, so the literal cannot break out of the quoted string.
        validated = validate_batch_id(batch_id)
        rows = self._executor.query(
            "SELECT source_name, status, received_count, quarantined_count "
            "FROM ai_incident_commander.bronze_layer.ingest_batch "
            f"WHERE batch_id = '{validated}' "
            "ORDER BY source_name"
        )
        states: list[BatchSourceState] = []
        for row in rows:
            source_name = optional_string(row.get("source_name"))
            status = optional_string(row.get("status"))
            received = integer_value(row.get("received_count"))
            quarantined = integer_value(row.get("quarantined_count"))
            if source_name is None or status is None or received is None or quarantined is None:
                raise FleetPipelineError(
                    "Bronze batch manifest row is incomplete; inspect the table "
                    "instead of rerunning blindly"
                )
            states.append(BatchSourceState(source_name, status, received, quarantined))
        return tuple(states)

    def quarantine_breakdown(self, batch_id: str) -> tuple[QuarantineBreakdown, ...]:
        validated = validate_batch_id(batch_id)
        fqn = DEFAULT_SILVER_TARGET.table_fqn(QUARANTINE_TABLE)
        rows = self._executor.query(
            "SELECT source_name, rule_code, COUNT(*) AS quarantine_count "
            f"FROM {fqn} "
            f"WHERE source_batch_id = '{validated}' "
            "GROUP BY source_name, rule_code "
            "ORDER BY source_name, rule_code"
        )
        breakdown: list[QuarantineBreakdown] = []
        for row in rows:
            source_name = optional_string(row.get("source_name"))
            rule_code = optional_string(row.get("rule_code"))
            count = integer_value(row.get("quarantine_count"))
            if source_name is None or rule_code is None or count is None:
                raise FleetPipelineError("quarantine breakdown row is incomplete")
            breakdown.append(QuarantineBreakdown(source_name, rule_code, count))
        return tuple(breakdown)

    def gold_snapshot(
        self, incident_id: str, cutoff_utc: datetime
    ) -> GoldSnapshotState | None:
        try:
            inspection = self._gold_store.inspect(DEFAULT_GOLD_TARGET)
        except GoldError as error:
            raise FleetPipelineError(f"Gold target guard failed: {error}") from error
        if TIMELINE_TABLE not in {table.name for table in inspection.tables}:
            return None
        stored = self._executor.query(
            build_snapshot_query_sql(incident_id, cutoff_utc, DEFAULT_GOLD_TARGET) + " LIMIT 1"
        )
        if not stored:
            return None
        try:
            expected = (
                designed_quarantine_expectation(self._batch_id)
                if self._batch_id is not None
                else ()
            )
            verified = GoldDiagnosticReader(
                self._gold_store, expected_quarantines=expected
            ).query(incident_id, cutoff_utc)
        except GoldError as error:
            raise FleetPipelineError(
                "published Gold snapshot cannot be verified against current Silver "
                f"for {incident_id} at {cutoff_utc.isoformat()}: {error}"
            ) from error
        rows = [dict(row.values) for row in verified.timeline_rows]
        evidence_counts = Counter(str(row["evidence_type"]) for row in rows)
        return GoldSnapshotState(
            incident_id=incident_id,
            cutoff_utc=cutoff_utc,
            timeline_count=len(rows),
            evidence_counts=dict(evidence_counts),
            snapshot_sha256=gold_snapshot_sha256(rows),
            missing_telemetry=verified.context.missing_telemetry,
        )

    def visible_version(
        self,
        incident_id: str,
        cutoff_utc: datetime,
        source_name: str,
        source_record_id: str,
    ) -> int | None:
        rows = self._gold_store.load_context_rows(incident_id, cutoff_utc, None, None)
        return visible_source_version(rows, source_name, source_record_id, cutoff_utc)

    def corpus_snapshot(
        self, batch_id: str, manifest_version: str
    ) -> VerifiedSnapshot | None:
        """Verified v2 snapshot for one selector, or None when not published yet.

        ``SNAPSHOT_EMPTY``/``SNAPSHOT_NOT_FOUND`` mean the stage has not run
        (the orchestrator may execute it); every other guard failure is a
        durable read-back conflict and stops the run instead of
        republishing over drift.
        """
        if self._snapshot_reader is None:
            raise FleetPipelineError(
                "corpus snapshot probe is not configured with a Volume reader"
            )
        try:
            return self._snapshot_reader.read(
                SnapshotSelector(batch_id=batch_id, manifest_version=manifest_version)
            )
        except SnapshotError as error:
            if error.reason_code in {"SNAPSHOT_EMPTY", "SNAPSHOT_NOT_FOUND"}:
                return None
            raise FleetPipelineError(
                f"corpus snapshot read-back failed ({error.reason_code}): {error}"
            ) from error


class DatabricksFleetRunner:
    """Execute fleet stages through the existing guarded notebooks/functions."""

    def __init__(
        self,
        dbutils: object,
        spark: SparkSession,
        dataset: SyntheticDataset,
        *,
        project_src_path: str = "",
    ) -> None:
        self._notebooks = NotebookStageRunner(
            dbutils,  # type: ignore[arg-type]
            project_src_path=project_src_path,
        )
        self._spark = spark
        self._dataset = dataset

    def run_bronze(self, batch_id: str) -> None:
        if batch_id != self._dataset.batch_id:
            raise FleetPipelineError("Bronze child notebook only runs the verified primary batch")
        self._notebooks.run("bronze", "bronze_ingest", {"batch_id": batch_id})

    def run_silver(self, batch_id: str) -> None:
        self._notebooks.run("silver", "silver_normalize", {"batch_id": batch_id})

    def publish_corpus(
        self, batch_id: str, manifest_version: str
    ) -> CorpusPublishOutcome:
        """Publish via the existing guarded ``corpus_publish`` notebook entrypoint.

        The child notebook owns the allowlist/hash/URI/ownership guards
        and per-file read-back; this runner only checks that its exit
        payload names the same batch/selector with the fleet file count.
        The orchestrator still re-reads the durable snapshot through the
        probe before reporting the stage complete, so a notebook exit
        alone never proves publication.
        """
        if batch_id != self._dataset.batch_id:
            raise FleetPipelineError("corpus child notebook only runs the verified primary batch")
        payload = self._notebooks.run(
            "corpus",
            "corpus_publish",
            {"batch_id": batch_id, "manifest_version": manifest_version},
        )
        if payload.get("batch_id") != batch_id or payload.get("manifest_version") != manifest_version:
            raise FleetPipelineError("corpus notebook payload does not match the fleet selector")
        count = payload.get("document_count")
        if not isinstance(count, int) or isinstance(count, bool):
            raise FleetPipelineError("corpus notebook payload has no document_count")
        return CorpusPublishOutcome(document_count=count)

    def ingest_replay(self) -> ReplayOutcome:
        return ingest_replay_deliveries(
            fleet_replay_deliveries(self._dataset),
            batch_id=self._dataset.batch_id,
            config=self._dataset.config,
            store=DatabricksBronzeNotebookStore(self._spark),
            target=DEFAULT_BRONZE_TARGET,
        )

    def ingest_correction_bronze(self) -> None:
        ingest_bronze_notebook(
            correction_dataset(self._dataset),
            DatabricksBronzeNotebookStore(self._spark),
            DEFAULT_BRONZE_TARGET,
        )

    def publish_gold(self, incident_id: str, cutoff_utc: datetime) -> GoldPublishOutcome:
        executor = DatabricksSparkSqlExecutor(self._spark)
        store = DatabricksGoldStore(executor)
        result = GoldPublisher(store).publish(
            incident_id,
            cutoff_utc,
            expected_quarantines=designed_quarantine_expectation(self._dataset.batch_id),
        )
        # Same read-back the single-cutoff Gold notebook performs: success is
        # only reported once the stored snapshot matches the publisher result.
        verified = GoldDiagnosticReader(
            store,
            expected_quarantines=designed_quarantine_expectation(self._dataset.batch_id),
        ).query(
            incident_id,
            cutoff_utc,
            window_start_utc=result.window_start_utc,
            window_end_utc=result.window_end_utc,
        )
        if len(verified.timeline_rows) != result.timeline_count:
            raise FleetPipelineError("Gold read-back count does not match the published snapshot")
        return GoldPublishOutcome(
            timeline_count=result.timeline_count,
            evidence_counts=dict(result.evidence_counts),
        )
