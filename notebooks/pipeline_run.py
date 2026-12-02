# Databricks notebook source
# MAGIC %md
# MAGIC # Resumable Bronze -> Silver -> Gold -> corpus pipeline
# MAGIC
# MAGIC One notebook entry point for the whole medallion flow. It runs the four
# MAGIC sibling stage notebooks in contract order with the same batch, target and
# MAGIC manifest parameters. No Databricks Job/Workflow is created, and the
# MAGIC notebook never assumes permission to create one.
# MAGIC
# MAGIC Progress is not stored in a separate file: each stage's durable output is
# MAGIC the source of truth (Bronze/Silver batch status, Gold incident timeline,
# MAGIC Gold retrieval manifest + content-addressed files). A rerun therefore skips
# MAGIC every stage whose output reads back successfully, resumes at the first
# MAGIC stage that does not, and stops at a failing stage. `COMPLETE` is printed
# MAGIC and returned only after all four stages verify.
# MAGIC
# MAGIC Set `batch_id` from `stage-fixture`, plus the incident, UTC cutoff, optional
# MAGIC paired window and retrieval manifest version. The child notebooks must be
# MAGIC synced to the same folder as this notebook. Evaluator/rubric data is never
# MAGIC read or passed through here.

# COMMAND ----------

dbutils.widgets.text("batch_id", "", "Batch ID produced by stage-fixture")
dbutils.widgets.text("incident_id", "", "Incident ID")
dbutils.widgets.text(
    "diagnostic_cutoff_utc",
    "",
    "ISO-8601 observation cutoff with UTC offset",
)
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
dbutils.widgets.text("manifest_version", "", "Retrieval manifest version")
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import json
import sys
from datetime import datetime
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

from synthetic_incidents.databricks_pipeline import (
    DatabricksPipelineState,
    NotebookStageRunner,
)
from synthetic_incidents.pipeline_notebook import (
    PipelineError,
    PipelineRequest,
    PipelineRequestError,
    run_pipeline_notebook,
)
from synthetic_incidents.silver import parse_offset_timestamp


def optional_timestamp(widget_name: str) -> datetime | None:
    value = dbutils.widgets.get(widget_name).strip()
    return parse_offset_timestamp(value, widget_name) if value else None


try:
    request = PipelineRequest(
        batch_id=dbutils.widgets.get("batch_id").strip(),
        incident_id=dbutils.widgets.get("incident_id").strip(),
        diagnostic_cutoff_utc=parse_offset_timestamp(
            dbutils.widgets.get("diagnostic_cutoff_utc").strip(),
            "diagnostic_cutoff_utc",
        ),
        manifest_version=dbutils.widgets.get("manifest_version").strip(),
        window_start_utc=optional_timestamp("window_start_utc"),
        window_end_utc=optional_timestamp("window_end_utc"),
    )
except PipelineError as error:
    print(json.dumps(error.as_dict(), indent=2, sort_keys=True))
    raise
except Exception as error:
    failure = PipelineRequestError(f"Invalid pipeline widgets: {error}")
    print(json.dumps(failure.as_dict(), indent=2, sort_keys=True))
    raise failure from error

# COMMAND ----------

# Stage progress is read from the project tables, not from this notebook's exit
# value: a stage that wrote data and then lost its caller is still resumable.
state = DatabricksPipelineState.from_notebook(spark, dbutils.fs)
runner = NotebookStageRunner(
    dbutils,
    project_src_path=dbutils.widgets.get("project_src_path").strip(),
)

try:
    result = run_pipeline_notebook(request, state, runner)
except PipelineError as error:
    # Print the structured stop before failing the notebook run, so a learner
    # sees which stage failed and which earlier stages were already verified.
    print(json.dumps(error.as_dict(), indent=2, sort_keys=True))
    raise

payload = result.as_dict()
print(json.dumps(payload, indent=2, sort_keys=True))

# COMMAND ----------

# `COMPLETE` is reachable only through the verified result above.
dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
