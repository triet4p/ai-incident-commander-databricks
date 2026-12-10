# Databricks notebook source
# MAGIC %md
# MAGIC # Fleet pipeline: Bronze -> replay -> Silver -> publish-corpus -> chunks -> correction -> Gold x36
# MAGIC
# MAGIC One notebook entry point for the 24-incident fleet batch. It reads the
# MAGIC verified staged fixture for `batch_id`, then runs the guarded stages in
# MAGIC fixed order and reads durable state back after every step:
# MAGIC
# MAGIC 1. Bronze ingest of the primary batch (32,024 distinct records).
# MAGIC 2. Replay verification: the 348 second deliveries must already exist
# MAGIC    with the same key/version/hash; nothing is inserted.
# MAGIC 3. Silver normalization, accepted only as the designed `PARTIAL`:
# MAGIC    32,000 valid rows and exactly 24 `MISSING_FOREIGN_REFERENCE`
# MAGIC    orphan `trace_span` quarantines.
# MAGIC 4. Corpus publication (`publish-corpus`) of the primary batch's 108
# MAGIC    `document_version` files under `retrieval-corpus-v2`, via the
# MAGIC    existing `corpus_publish` notebook; every file hash and manifest
# MAGIC    row is read back (108 files / 108 rows). V1 files are not mutated.
# MAGIC 5. Structural chunk materialization at `section` / 600 bytes /
# MAGIC    overlap 0 / UTF-8 (888 chunks), verified by span coverage and a
# MAGIC    deterministic rebuild. No index is created.
# MAGIC 6. Correction delivery as a separate Bronze batch (24 version-2
# MAGIC    `latency_ms` records available at primary cutoff + 30 minutes),
# MAGIC    then its own Silver normalization. The primary batch is not mutated.
# MAGIC 7. Gold publication in a loop over all 36 `(incident_id, cutoff)`
# MAGIC    pairs (24 primary + 12 secondary), each read back and recorded in
# MAGIC    the printed ledger. A snapshot at the primary cutoff sees the
# MAGIC    corrected sample at version 1; a secondary-cutoff snapshot sees
# MAGIC    version 2. Missing telemetry stays an explicit gap, never zero.
# MAGIC
# MAGIC Progress is derived from durable tables, never from a child notebook's
# MAGIC exit value, so rerunning the same widgets resumes where a failed run
# MAGIC stopped. The `manifest_version` widget defaults to the pinned v2
# MAGIC selector `retrieval-corpus-v2` and enables stages 4-5; clearing it
# MAGIC runs the structured stages only. No index is created and no
# MAGIC evaluator/label data is read here. Sync the
# MAGIC `docs/notebook-pipeline.md`.

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Batch ID produced by stage-fixture (fleet batch)")
dbutils.widgets.text(
    "manifest_version",
    "retrieval-corpus-v2",
    "Corpus selector; retrieval-corpus-v2 enables publish-corpus + chunks, empty = structured only",
)
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import json
import sys
from collections import Counter
from pathlib import Path


def project_source_root() -> Path:
    """Find the synced package without relying on a user-specific workspace path."""
    candidates: list[Path] = []
    override = dbutils.widgets.get("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate / "src"
    raise RuntimeError(
        "Cannot find synthetic_incidents; sync the repository and set project_src_path"
    )


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

from synthetic_incidents.databricks_bronze import VolumeStagedFiles
from synthetic_incidents.databricks_fleet_pipeline import (
    DatabricksFleetProbe,
    DatabricksFleetRunner,
)
from synthetic_incidents.fleet_pipeline import (
    EXPECTED_PRIMARY_RECORD_COUNT,
    EXPECTED_RECEIVED_BY_SOURCE,
    FleetPipelineError,
    FleetPipelineRequest,
    fleet_correction_keys,
    fleet_cutoff_plan,
    run_fleet_pipeline,
)
from synthetic_incidents.staged_fixture import read_staged_fixture, staged_fixture_root, validate_staged_fixture_root

# Spark returns TIMESTAMP values in session-local time. Pin UTC before any
# stage reads Bronze/Silver so the contract parsers see the persisted instants.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# The staged fixture is the only input allowed to define the batch: manifest,
# per-file hashes, counts and the logical hash all verify before any write.
batch_id_widget = dbutils.widgets.get("batch_id").strip()
fixture_root = validate_staged_fixture_root(staged_fixture_root(batch_id_widget), batch_id_widget)
dataset = read_staged_fixture(VolumeStagedFiles(dbutils), fixture_root, batch_id_widget)

received_by_source = dict(sorted(Counter(record.source_name for record in dataset.records).items()))
if dataset.batch_id != batch_id_widget or received_by_source != dict(
    sorted(EXPECTED_RECEIVED_BY_SOURCE.items())
):
    raise FleetPipelineError(
        "staged fixture does not match the fleet primary ledger: "
        f"batch={dataset.batch_id} sources={received_by_source}"
    )
print(
    json.dumps(
        {
            "stage": "fixture_verified",
            "batch_id": dataset.batch_id,
            "record_count": len(dataset.records),
            "expected_record_count": EXPECTED_PRIMARY_RECORD_COUNT,
            "logical_sha256": dataset.logical_sha256,
        },
        indent=2,
        sort_keys=True,
    )
)

# COMMAND ----------

manifest_widget = dbutils.widgets.get("manifest_version").strip()
request = FleetPipelineRequest(
    batch_id=dataset.batch_id,
    cutoffs=fleet_cutoff_plan(dataset),
    correction_keys=fleet_correction_keys(dataset),
    manifest_version=manifest_widget or None,
    publish_corpus=bool(manifest_widget),
)
probe = DatabricksFleetProbe.from_notebook(spark, fs=dbutils.fs, batch_id=batch_id_widget)
runner = DatabricksFleetRunner(
    dbutils,
    spark,
    dataset,
    project_src_path=dbutils.widgets.get("project_src_path").strip(),
)

try:
    result = run_fleet_pipeline(request, probe, runner)
except FleetPipelineError as error:
    # Print the partial ledger (verified stages and Gold pairs so far) before
    # failing, so a rerun can resume from exactly the durable state shown.
    print(json.dumps(error.as_dict(), indent=2, sort_keys=True))
    raise

payload = result.as_dict()
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

# `COMPLETE` is reachable only after all 36 Gold read-backs verified above.
dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
