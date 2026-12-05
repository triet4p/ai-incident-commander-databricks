# Databricks notebook source
# MAGIC %md
# MAGIC # Read an allowlisted retrieval snapshot
# MAGIC
# MAGIC Read one exact `(batch_id, manifest_version)` from the Gold allowlist and only
# MAGIC then read the Volume bytes referenced by those rows. Guards run in order:
# MAGIC selector, unique business keys, positive `RUNBOOK`/`POSTMORTEM` kind, fixed
# MAGIC content-addressed URI, canonical snapshot fingerprint, then per-file hash and
# MAGIC strict UTF-8 decode. No directory listing, glob, fallback file, Silver read,
# MAGIC evaluator data or write is involved.
# MAGIC
# MAGIC The notebook exits with body-free metadata: selector, fingerprint, status and
# MAGIC document keys. A snapshot guard failure stops the notebook with a reason code.
# MAGIC Running this locally or through SQL Warehouse does not prove notebook runtime
# MAGIC permissions; that remains a separate workspace gate.

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Gold retrieval manifest batch ID")
dbutils.widgets.text("manifest_version", "", "Gold retrieval manifest version")
dbutils.widgets.text(
    "expected_snapshot_sha256",
    "",
    "Optional pinned snapshot fingerprint from a previous verified run",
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

from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader
from synthetic_incidents.retrieval_snapshot import SnapshotSelector, snapshot_summary

spark.conf.set("spark.sql.session.timeZone", "UTC")
selector = SnapshotSelector(
    batch_id=dbutils.widgets.get("batch_id").strip(),
    manifest_version=dbutils.widgets.get("manifest_version").strip(),
)
expected = dbutils.widgets.get("expected_snapshot_sha256").strip().lower() or None

# Spark selects exact selector rows; dbutils.fs reads only each verified URI.
reader = DatabricksSnapshotReader(spark, dbutils.fs)
snapshot = reader.read(selector, expected_snapshot_sha256=expected)
payload = snapshot_summary(snapshot)
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
