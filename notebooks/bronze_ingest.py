# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion from a staged fixture
# MAGIC
# MAGIC This notebook reads one batch-scoped staged fixture from the approved
# MAGIC Bronze Volume, verifies its manifest and content hashes, and ingests the
# MAGIC raw source rows plus batch metadata into:
# MAGIC
# MAGIC - `ai_incident_commander.bronze_layer.ingest_batch`
# MAGIC - `ai_incident_commander.bronze_layer.source_record`
# MAGIC
# MAGIC The target is fixed. Existing objects must carry the project owner
# MAGIC marker, and a conflicting batch/payload stops the notebook before any
# MAGIC data write. Running the same fixture again inserts nothing.
# MAGIC
# MAGIC Set `batch_id` to the batch produced by `stage-fixture`. Leave
# MAGIC `staged_fixture_root` empty to use the approved path derived from the
# MAGIC batch, or pass the exact same path to make the dependency explicit.

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Batch ID (batch-...)")
dbutils.widgets.text(
    "staged_fixture_root",
    "",
    "Staged fixture directory (empty = approved batch path)",
)
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import json
import sys
from pathlib import Path


def project_source_root() -> Path:
    """Locate the synced repository source without assuming a fixed user path.

    Databricks Git folders and Workspace Files expose the repository at a
    user-specific path. The caller may pass that path explicitly; otherwise
    this walks up from the notebook working directory looking for the package
    layout. Evaluator data and secrets are never read here.
    """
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

from synthetic_incidents.bronze import DEFAULT_BRONZE_TARGET
from synthetic_incidents.bronze_notebook import ingest_bronze_notebook
from synthetic_incidents.databricks_bronze import (
    DatabricksBronzeNotebookStore,
    VolumeStagedFiles,
)
from synthetic_incidents.staged_fixture import (
    MAX_STAGED_FILE_BYTES,
    read_staged_fixture,
    staged_fixture_root,
    validate_staged_fixture_root,
)

# COMMAND ----------

batch_id = dbutils.widgets.get("batch_id").strip()
root_parameter = dbutils.widgets.get("staged_fixture_root").strip()
fixture_root = validate_staged_fixture_root(
    root_parameter or staged_fixture_root(batch_id),
    batch_id,
)
fixture = read_staged_fixture(VolumeStagedFiles(dbutils), fixture_root, batch_id)

print(
    json.dumps(
        {
            "stage": "fixture_verified",
            "batch_id": fixture.batch_id,
            "source_count": len({record.source_name for record in fixture.records}),
            "record_count": len(fixture.records),
            "logical_sha256": fixture.logical_sha256,
            "fixture_root": fixture_root,
            "max_staged_file_bytes": MAX_STAGED_FILE_BYTES,
        },
        indent=2,
        sort_keys=True,
    )
)

# COMMAND ----------

result = ingest_bronze_notebook(
    fixture,
    DatabricksBronzeNotebookStore(spark),
    DEFAULT_BRONZE_TARGET,
)
payload = result.as_dict()
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

# The next pipeline stage consumes this JSON to decide whether the next stage may run. The status
# is read back from the table, never inferred from the fact that writes ran.
dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
