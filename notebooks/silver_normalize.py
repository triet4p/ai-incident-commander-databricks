# Databricks notebook source
# MAGIC %md
# MAGIC # Silver normalization from Bronze
# MAGIC
# MAGIC This notebook reads one completed batch from the fixed Bronze tables and
# MAGIC writes guarded, contract-shaped Silver rows plus quarantine records to
# MAGIC `ai_incident_commander.silver_layer`. The existing normalizer owns the
# MAGIC business rules; this notebook supplies Databricks Spark execution only.
# MAGIC
# MAGIC Set `batch_id` to the batch created by the Bronze notebook. Re-running the
# MAGIC same batch is insert-only and verifies the existing rows and status rather
# MAGIC than changing prior data. Workspace execution is a separate verification gate;
# MAGIC local tests do not prove Spark/Delta behavior in a real workspace.


# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Completed Bronze batch ID")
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

from synthetic_incidents.databricks_spark_sql import DatabricksSparkSqlExecutor
from synthetic_incidents.databricks_silver import DatabricksSilverStore
from synthetic_incidents.silver import SilverNormalizer

# Spark returns timestamp columns as session-local datetimes. Pinning UTC makes
# the shared offset-aware Silver parser interpret those persisted values exactly.
spark.conf.set("spark.sql.session.timeZone", "UTC")
batch_id = dbutils.widgets.get("batch_id").strip()
if not batch_id:
    raise ValueError("batch_id is required")

result = SilverNormalizer(
    DatabricksSilverStore(DatabricksSparkSqlExecutor(spark))
).normalize(batch_id)
payload = {
    "batch_id": result.batch_id,
    "source_count": result.source_count,
    "normalized_count": result.normalized_count,
    "quarantined_count": result.quarantined_count,
    "status": result.status,
}
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

# The orchestrator reaches this point only after target guards and read-back pass.
dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
