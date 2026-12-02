# Databricks notebook source
# MAGIC %md
# MAGIC # Retrieval corpus publication
# MAGIC
# MAGIC Publish one completed Silver batch through the positive `RUNBOOK`/`POSTMORTEM`
# MAGIC allowlist. Shared corpus guards retain source versions and hashes, write exact
# MAGIC content-addressed URIs without overwrite, verify file bytes, and insert-only merge
# MAGIC the Gold manifest. The notebook uses its Spark session and `dbutils.fs`; it does
# MAGIC not invoke a local runner, scan staging, read evaluator data, or create an index.
# MAGIC
# MAGIC Workspace execution is a separate gate. Local tests do not prove Volume permissions,
# MAGIC Unity Catalog metadata behavior, or Spark/Delta behavior in a real workspace.

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "SILVER_COMPLETE batch ID")
dbutils.widgets.text("manifest_version", "", "Retrieval manifest version")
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

from synthetic_incidents.corpus import CorpusPublisher
from synthetic_incidents.databricks_spark_corpus import DatabricksSparkCorpusStore

spark.conf.set("spark.sql.session.timeZone", "UTC")
batch_id = dbutils.widgets.get("batch_id").strip()
manifest_version = dbutils.widgets.get("manifest_version").strip()
if not batch_id:
    raise ValueError("batch_id is required")
if not manifest_version:
    raise ValueError("manifest_version is required")

# The shared publisher owns allowlist, conflict, replay, and read-back behavior;
# this adapter keeps every operation inside the notebook runtime.
store = DatabricksSparkCorpusStore(spark, dbutils.fs)
result = CorpusPublisher(store).publish(batch_id, manifest_version)
payload = {
    "batch_id": result.batch_id,
    "manifest_version": result.manifest_version,
    "document_count": result.document_count,
    "volume_uri": result.volume_uri,
    "manifest_table": "ai_incident_commander.gold_layer.retrieval_document_manifest",
}
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
