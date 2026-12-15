# Databricks notebook source
# MAGIC %md
# MAGIC # Scorer input assembly (separate assembler identity)
# MAGIC
# MAGIC Stages one arm's scorer input -- ``freeze.json`` + ``labels.json``
# MAGIC + ``producer.json`` -- into a NEW per-arm assembly root inside the
# MAGIC scorer-only frozen-inputs zone, so the scorer contract can later
# MAGIC consume the trio from a single directory. The freeze/labels bytes
# MAGIC are copied verbatim from the producer-less lock root and the
# MAGIC producer bytes verbatim from the exact-key placement directory;
# neither source root is modified, and the lock root never gains a
# MAGIC producer file. A dual-source provenance record in the assembly
# MAGIC root binds both source roots, every file digest, the freeze
# MAGIC identity, the case-set hash and the exact placement key.
# MAGIC
# MAGIC Run this notebook only under a dedicated assembler identity that
# MAGIC can read the lock and placement roots and write the new assembly
# MAGIC root. It must not be the App service principal and must not be the
# MAGIC job placement identity; the caller declares the expected
# MAGIC assembler identity and the run refuses to proceed under any other
# MAGIC identity, and also refuses when the runtime identity matches the
# MAGIC identity recorded as having placed the producer bundle. Granting
# MAGIC that identity its read/write access is a separate, approved zone
# MAGIC administration step -- this notebook never changes ACLs.
# MAGIC
# MAGIC Every expected digest and key part is a widget: the freeze and
# MAGIC labels file digests and the producer file digest are checked
# MAGIC against the stored bytes, the freeze identity and case-set hash
# MAGIC are recomputed, invariant pins and claim sets must match the lock
# MAGIC exactly, and the placement key is re-bound against producer pins
# MAGIC and placement provenance. All checks run before any write; the
# MAGIC destination root must not exist, every write refuses overwrite,
# MAGIC and each staged file is read back and hash-compared. Assembly
# MAGIC executes no scoring and does not open holdout: the exit records
# MAGIC ``holdout_opened=false`` and ``scoring_executed=false``.
# MAGIC
# MAGIC Widgets: lock_root, placement_root, assembly_root, expected_arm,
# MAGIC expected_case_id, expected_run_id, expected_mcp_call_id,
# MAGIC expected_citation_id, expected_ref_id, expected_bundle_sha256,
# MAGIC expected_freeze_sha256, expected_labels_sha256, expected_freeze_id,
# MAGIC expected_case_set_sha256, expected_assembler_identity,
# MAGIC project_src_path.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text("lock_root", "", "Producer-less lock root in the zone (read)")
dbutils.widgets.text(
    "placement_root", "", "Exact-key placement directory in the zone (read)"
)
dbutils.widgets.text(
    "assembly_root", "", "NEW per-arm assembly root in the zone (must not exist)"
)
dbutils.widgets.text(
    "expected_arm", "", "Exact arm to assemble (direct or on-demand)"
)
dbutils.widgets.text("expected_case_id", "", "Exact case_id in the placement key")
dbutils.widgets.text("expected_run_id", "", "Exact app run_id in the placement key")
dbutils.widgets.text(
    "expected_mcp_call_id", "", "Exact mcp_call_id (required for MCP arms)"
)
dbutils.widgets.text("expected_citation_id", "", "Exact citation_id in the key")
dbutils.widgets.text("expected_ref_id", "", "Exact result ref_id in the key")
dbutils.widgets.text(
    "expected_bundle_sha256", "", "sha256 of the placed producer.json file bytes"
)
dbutils.widgets.text(
    "expected_freeze_sha256", "", "sha256 of the locked freeze.json file bytes"
)
dbutils.widgets.text(
    "expected_labels_sha256", "", "sha256 of the locked labels.json file bytes"
)
dbutils.widgets.text("expected_freeze_id", "", "Locked freeze identity (recomputed)")
dbutils.widgets.text(
    "expected_case_set_sha256", "", "Locked case-set hash (recomputed)"
)
dbutils.widgets.text(
    "expected_assembler_identity",
    "",
    "Approved assembler identity this run must execute as",
)
dbutils.widgets.text("project_src_path", "", "Repository root in the Git folder")

# COMMAND ----------

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only/frozen_inputs"


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def zone_dir(raw: str, name: str) -> str:
    if not raw or "\\" in raw or ".." in raw.split("/"):
        raise ValueError(f"{name} must be a forward-slash zone path")
    normalized = raw.rstrip("/")
    if normalized != ZONE_ROOT and not normalized.startswith(ZONE_ROOT + "/"):
        raise ValueError(f"{name} outside the frozen-inputs zone")
    return normalized


def project_roots() -> tuple[Path, Path]:
    """Locate (repo_root, src_root) following the other notebooks' pattern."""
    candidates: list[Path] = []
    override = widget("project_src_path")
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate.parent, candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate, candidate / "src"
    raise RuntimeError("Cannot find synthetic_incidents; sync the repository")


def current_identity() -> str:
    try:
        return str(spark.sql("SELECT current_user()").first()[0])
    except Exception:
        try:
            from databricks.sdk import WorkspaceClient

            return str(WorkspaceClient().current_user.me().user_name or "")
        except Exception:
            return "unavailable"


def exit_with(payload: dict) -> None:
    dbutils.notebook.exit(json.dumps(payload, sort_keys=True))


class DbutilsFiles:
    """VolumeFiles over DBFS paths, with overwrite refused at the sink."""

    def read_text(self, path: str) -> str:
        return str(dbutils.fs.head(path, 100_000_000))

    def exists(self, path: str) -> bool:
        try:
            dbutils.fs.ls(path)
            return True
        except Exception:
            return False

    def mkdirs(self, path: str) -> None:
        dbutils.fs.mkdirs(path)

    def put_no_overwrite(self, path: str, text: str) -> None:
        dbutils.fs.put(path, text, overwrite=False)


repo_root, source_root = project_roots()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

from synthetic_incidents import answer_assembly  # noqa: E402
from synthetic_incidents.answer_assembly import (  # noqa: E402
    AssemblyUnavailable,
    assemble_scorer_input,
)

module_file = Path(answer_assembly.__file__).resolve()
if not module_file.is_relative_to(repo_root.resolve()):
    raise AssertionError("answer_assembly module outside the synced Git folder")

# COMMAND ----------

identity = current_identity()
base_exit: dict = {
    "status": "FAIL",
    "stage": "init",
    "identity": {"current_user": identity},
    "holdout_opened": False,
    "scoring_executed": False,
}

expected_identity = widget("expected_assembler_identity")
if not expected_identity:
    base_exit["stage"] = "identity_not_declared"
    exit_with(base_exit)
if identity != expected_identity:
    # A wrong-identity run (App, placement job, or anyone else) must not
    # even read the lock/placement roots through this entrypoint.
    base_exit["stage"] = "identity_mismatch"
    exit_with(base_exit)

try:
    lock_root = zone_dir(widget("lock_root"), "lock_root")
    placement_root = zone_dir(widget("placement_root"), "placement_root")
    assembly_root = zone_dir(widget("assembly_root"), "assembly_root")
except ValueError as error:
    base_exit["stage"] = "path_invalid"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

try:
    summary = assemble_scorer_input(
        files=DbutilsFiles(),
        lock_root=lock_root,
        placement_root=placement_root,
        assembly_root=assembly_root,
        expected_arm=widget("expected_arm"),
        expected_case_id=widget("expected_case_id"),
        expected_run_id=widget("expected_run_id"),
        expected_mcp_call_id=widget("expected_mcp_call_id"),
        expected_citation_id=widget("expected_citation_id"),
        expected_ref_id=widget("expected_ref_id"),
        expected_bundle_sha256=widget("expected_bundle_sha256"),
        expected_freeze_sha256=widget("expected_freeze_sha256"),
        expected_labels_sha256=widget("expected_labels_sha256"),
        expected_freeze_id=widget("expected_freeze_id"),
        expected_case_set_sha256=widget("expected_case_set_sha256"),
        assembled_by=identity,
        assembled_at_utc=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    )
except AssemblyUnavailable as error:
    base_exit["stage"] = error.stage
    exit_with(base_exit)
except Exception as error:  # closed label only; no payload text leaves
    base_exit["stage"] = "assembly_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

base_exit.update(summary)
exit_with(base_exit)
