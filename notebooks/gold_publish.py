# Databricks notebook source
# MAGIC %md
# MAGIC # Gold diagnostic publication
# MAGIC
# MAGIC Publish one immutable diagnostic snapshot for an explicit incident and UTC cutoff.
# MAGIC The existing Gold publisher owns Silver validation, incident/evidence scope, late-data
# MAGIC visibility, lineage, insert-only replay, and conflict detection; this notebook supplies
# MAGIC the Spark execution boundary and a compact, label-free result for learners.
# MAGIC
# MAGIC Run after the relevant Silver batches are complete. The workspace notebook gate is
# MAGIC separate: local tests do not prove Spark, Delta, Unity Catalog, or workspace permissions.

# COMMAND ----------

dbutils.widgets.text("incident_id", "", "Incident ID")
dbutils.widgets.text("diagnostic_cutoff_utc", "", "ISO-8601 cutoff with UTC offset")
dbutils.widgets.text(
    "window_start_utc",
    "",
    "Optional ISO-8601 event window start (requires end)",
)
dbutils.widgets.text(
    "window_end_utc",
    "",
    "Optional ISO-8601 event window end (requires start)",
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

from synthetic_incidents.databricks_gold import DatabricksGoldStore
from synthetic_incidents.databricks_spark_sql import DatabricksSparkSqlExecutor
from synthetic_incidents.gold import GoldDiagnosticReader, GoldPublisher
from synthetic_incidents.silver import parse_offset_timestamp

# Spark exposes TIMESTAMP values according to this session setting. Pinning it before
# any Gold reads keeps cutoff/window comparisons aligned with the contract's UTC instants.
spark.conf.set("spark.sql.session.timeZone", "UTC")
incident_id = dbutils.widgets.get("incident_id").strip()
if not incident_id:
    raise ValueError("incident_id is required")
cutoff = parse_offset_timestamp(
    dbutils.widgets.get("diagnostic_cutoff_utc").strip(), "diagnostic_cutoff_utc"
)
window_start_text = dbutils.widgets.get("window_start_utc").strip()
window_end_text = dbutils.widgets.get("window_end_utc").strip()
if bool(window_start_text) != bool(window_end_text):
    raise ValueError("window_start_utc and window_end_utc must be supplied together")
window_start = (
    parse_offset_timestamp(window_start_text, "window_start_utc")
    if window_start_text
    else None
)
window_end = (
    parse_offset_timestamp(window_end_text, "window_end_utc") if window_end_text else None
)

store = DatabricksGoldStore(DatabricksSparkSqlExecutor(spark))
result = GoldPublisher(store).publish(
    incident_id,
    cutoff,
    window_start_utc=window_start,
    window_end_utc=window_end,
)
# Read back through the same contract-aware path: this detects a snapshot that no longer
# matches current Silver instead of reporting success merely because the MERGE returned.
verified = GoldDiagnosticReader(store).query(
    incident_id,
    cutoff,
    window_start_utc=result.window_start_utc,
    window_end_utc=result.window_end_utc,
)
if len(verified.timeline_rows) != result.timeline_count:
    raise RuntimeError("Gold read-back count does not match the published snapshot")

payload = {
    "incident_id": result.incident_id,
    "diagnostic_cutoff_utc": result.diagnostic_cutoff_utc.isoformat(),
    "window_start_utc": result.window_start_utc.isoformat(),
    "window_end_utc": result.window_end_utc.isoformat(),
    "timeline_count": result.timeline_count,
    "evidence_counts": dict(result.evidence_counts),
    "scope_service_ids": list(result.scope_service_ids),
    "missing_telemetry": [
        {
            "service_id": gap.service_id,
            "evidence_type": gap.evidence_type,
            "window_start_utc": gap.window_start_utc.isoformat(),
            "window_end_utc": gap.window_end_utc.isoformat(),
        }
        for gap in result.missing_telemetry
    ],
}
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

# The publisher and contract-aware read-back succeed before a consumer sees this result.
dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
