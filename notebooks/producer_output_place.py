# Databricks notebook source
# MAGIC %md
# MAGIC # Producer output placement (trusted setup)
# MAGIC
# MAGIC Reads exactly one claim-level producer bundle row from the app-owned
# MAGIC Lakebase store **server-side**, selected by the exact placement key
# MAGIC the caller names (case/split/arm/run/call/citation/ref/hash) --
# MAGIC never the newest row, so a later run can never be placed in place
# MAGIC of the intended one (the bundle is persisted by the App under its
# MAGIC own service principal; this notebook only reads it back under the
# MAGIC job owner's identity, minted through the SDK control plane -- no
# MAGIC bearer token is exposed to the job runtime and no bundle byte
# MAGIC transits a developer machine). The stored sha256, the closed bundle
# MAGIC shape and the run/call/citation/ref join across row columns, case
# MAGIC pins and trace event are validated against that key; a holdout
# MAGIC bundle is refused unless ``open_holdout=true`` explicitly approves
# MAGIC it, so an unapproved holdout can never be staged for the scorer
# MAGIC through this path. The bundle is then placed under the scorer-only
# MAGIC frozen-inputs zone beside a provenance record naming the source
# MAGIC table/row, the placement key and this run's runtime identity. The
# MAGIC App service principal cannot write the zone (deny by design); this
# MAGIC notebook is the trusted-setup step that does, running from the Git
# MAGIC folder. Nothing here reads labels, verdicts or any scorer-only
# MAGIC bundle other than writing the producer side.
# MAGIC
# MAGIC The App ``trace_event`` is transported verbatim into the approved
# MAGIC MLflow experiment under tags carrying the producer run/call/citation
# MAGIC keys, then read back through the MLflow API and sha-compared with
# MAGIC the stored bytes -- the join is checked by key and hash, never by
# MAGIC time proximity. The notebook exit is body-free: identifiers, hashes,
# MAGIC counts and assertion booleans only.
# MAGIC Widgets: frozen_dir, placement_tag, trace_experiment_id,
# MAGIC lakebase_endpoint, lakebase_database, project_src_path,
# MAGIC expected_case_id, expected_split, expected_arm, expected_run_id,
# MAGIC expected_mcp_call_id, expected_citation_id, expected_ref_id,
# MAGIC expected_bundle_sha256, open_holdout.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text(
    "frozen_dir",
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/producer-pipe",
    "Producer placement root inside the scorer-only zone",
)
dbutils.widgets.text("placement_tag", "pipe-1", "Placement directory tag (new only)")
dbutils.widgets.text(
    "trace_experiment_id", "3151670112221752", "Approved MLflow experiment id"
)
dbutils.widgets.text(
    "lakebase_endpoint",
    "projects/s07-memory-lab/branches/production/endpoints/primary",
    "Lakebase endpoint holding the app-owned producer bundle store",
)
dbutils.widgets.text(
    "lakebase_database", "databricks_postgres", "Postgres database of the endpoint"
)
dbutils.widgets.text("project_src_path", "", "Repository root in the Git folder")
dbutils.widgets.text("expected_case_id", "", "Exact case_id to place")
dbutils.widgets.text("expected_split", "dev", "Exact split to place (dev or holdout)")
dbutils.widgets.text(
    "expected_arm", "", "Exact arm to place (direct, preload or on-demand)"
)
dbutils.widgets.text("expected_run_id", "", "Exact app run_id to place")
dbutils.widgets.text(
    "expected_mcp_call_id", "", "Exact mcp_call_id (required for MCP arms)"
)
dbutils.widgets.text("expected_citation_id", "", "Exact citation_id if known")
dbutils.widgets.text("expected_ref_id", "", "Exact result ref_id to place")
dbutils.widgets.text(
    "expected_bundle_sha256", "", "Expected stored bundle sha256 if known"
)
dbutils.widgets.text(
    "open_holdout", "false", "true only for an explicitly approved holdout opening"
)

# COMMAND ----------

import hashlib
import importlib.util
import json
import re
import sys
import tempfile
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only/frozen_inputs"
_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
SOURCE_TABLE = "incident_memory_app.producer_bundles_v1"


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def zone_dir(raw: str) -> str:
    """Normalize a widget path and require it inside the frozen-inputs zone."""
    if not raw or "\\" in raw or ".." in raw.split("/"):
        raise ValueError(f"frozen_dir must be a forward-slash zone path: {raw!r}")
    normalized = raw.rstrip("/")
    if normalized != ZONE_ROOT and not normalized.startswith(ZONE_ROOT + "/"):
        raise ValueError(f"frozen_dir outside the frozen-inputs zone: {normalized}")
    return normalized


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(text: str) -> str:
    return sha256(text.encode("utf-8")).hexdigest()


def exit_with(payload: dict) -> None:
    dbutils.notebook.exit(json.dumps(payload, sort_keys=True))


def load_bundle_store_module():
    """Load the app bundle-store module from this Git folder checkout."""
    candidates: list[Path] = []
    override = widget("project_src_path").strip()
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        module_path = candidate / "apps" / "ai-incident-commander" / "producer_bundle_store.py"
        if module_path.is_file():
            spec = importlib.util.spec_from_file_location(
                "producer_bundle_store_place", module_path
            )
            if spec is None or spec.loader is None:
                continue
            module = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = module
            spec.loader.exec_module(module)
            return module
    raise RuntimeError("STORE_MODULE_NOT_FOUND")


def owner_connect_factory(endpoint_name: str, database: str):
    """Mint-per-connection factory under the job owner's runtime identity.

    The credential is minted through the SDK control plane (the job runtime
    authenticates its own identity internally; no token is ever exposed to
    notebook code) and lives only inside one connection call.
    """
    import psycopg
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    endpoint = client.postgres.get_endpoint(name=endpoint_name)
    hosts = getattr(getattr(endpoint, "status", None), "hosts", None)
    host = (
        getattr(hosts, "host", None)
        or getattr(hosts, "read_write_host", None)
        or getattr(hosts, "read_write_pooled_host", None)
    )
    if not isinstance(host, str) or not host:
        raise RuntimeError("HOST_UNAVAILABLE")
    user_name = str(getattr(client.current_user.me(), "user_name", "") or "")
    if not user_name:
        raise RuntimeError("IDENTITY_UNAVAILABLE")

    def connect() -> object:
        token = client.postgres.generate_database_credential(
            endpoint=endpoint_name
        ).token
        return psycopg.connect(
            host=host,
            port=5432,
            dbname=database,
            user=user_name,
            password=token,
            sslmode="require",
            connect_timeout=30,
        )

    return connect


# COMMAND ----------

frozen_root = zone_dir(widget("frozen_dir"))
placement_tag = widget("placement_tag")
experiment_id = widget("trace_experiment_id")
endpoint_name = widget("lakebase_endpoint")
database = widget("lakebase_database")
expected_case_id = widget("expected_case_id")
expected_split = widget("expected_split")
expected_arm = widget("expected_arm")
expected_run_id = widget("expected_run_id")
expected_mcp_call_id = widget("expected_mcp_call_id")
expected_citation_id = widget("expected_citation_id")
expected_ref_id = widget("expected_ref_id")
expected_bundle_sha256 = widget("expected_bundle_sha256")
holdout_approved = widget("open_holdout") == "true"

base_exit: dict = {
    "status": "FAIL",
    "stage": "init",
    "bundle_placed": False,
    "mlflow_readback": False,
    "source_table": SOURCE_TABLE,
}

base_exit.update(
    {
        "expected_case_id": expected_case_id,
        "expected_split": expected_split,
        "expected_arm": expected_arm,
        "expected_run_id": expected_run_id,
    }
)

if not _TAG_RE.fullmatch(placement_tag) or ".." in placement_tag:
    base_exit["stage"] = "tag_invalid"
    exit_with(base_exit)

if expected_split not in ("dev", "holdout"):
    base_exit["stage"] = "split_not_approved"
    exit_with(base_exit)
if expected_split == "holdout" and not holdout_approved:
    # An unapproved holdout bundle must never be staged for the scorer.
    base_exit["stage"] = "holdout_not_approved"
    exit_with(base_exit)

store_module = None
row = None
try:
    store_module = load_bundle_store_module()
    connect = owner_connect_factory(endpoint_name, database)
    row = store_module.ProducerBundleStore(connect).read_by_key(
        expected_run_id,
        case_id=expected_case_id or None,
        mcp_call_id=expected_mcp_call_id or None,
        citation_id=expected_citation_id or None,
    )
    matched = store_module.match_bundle_row(
        row,
        case_id=expected_case_id,
        split=expected_split,
        arm=expected_arm,
        run_id=expected_run_id,
        mcp_call_id=expected_mcp_call_id,
        citation_id=expected_citation_id,
        ref_id=expected_ref_id,
        bundle_sha256=expected_bundle_sha256,
        holdout_approved=holdout_approved,
    )
except Exception as error:  # closed label only; no exception text leaves
    closed_stage = getattr(error, "stage", None)
    if (
        store_module is not None
        and isinstance(error, store_module.StoreUnavailable)
        and isinstance(closed_stage, str)
    ):
        base_exit["stage"] = closed_stage
    else:
        base_exit["stage"] = "read_failed"
        base_exit["error_class"] = type(error).__name__
    if row is not None:
        base_exit["bundle_version"] = row.get("bundle_version")
    exit_with(base_exit)

bundle = matched["bundle"]
trace_event = matched["trace_event"]
case = matched["case"]
run_id = matched["run_id"]
mcp_call_id = matched["mcp_call_id"]
citation_id = matched["citation_id"]
ref_id = matched["ref_id"]
bundle_text = canonical(bundle)
trace_text = canonical(trace_event)
bundle_sha256 = matched["bundle_sha256"]
trace_event_sha256 = digest(trace_text)

base_exit.update(
    {
        "stage": "read",
        "case_id": case.get("case_id"),
        "split": matched["split"],
        "arm": matched["arm"],
        "case_status": case.get("status"),
        "bundle_version": matched["bundle_version"],
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "citation_id": citation_id,
        "ref_id": ref_id,
        "stored_sha256": matched["stored_sha256"],
        "claims": len(case["claims"]),
        "delivered": len(case["delivered_evidence_keys"]),
        "bundle_sha256": bundle_sha256,
        "trace_event_sha256": trace_event_sha256,
        "placement_tag": placement_tag,
    }
)

# COMMAND ----------

placement_dir = f"{frozen_root}/{placement_tag}"
try:
    dbutils.fs.ls(placement_dir)
    base_exit["stage"] = "dir_exists"
    exit_with(base_exit)
except Exception:
    pass  # absent is the expected path; the writes below refuse overwrites

from databricks.sdk import WorkspaceClient

placed_by = str(getattr(WorkspaceClient().current_user.me(), "user_name", "") or "")
dbutils.fs.mkdirs(placement_dir)
provenance = {
    "schema": "producer-placement-provenance/v1",
    "placed_by": placed_by,
    "placed_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    "placement_dir": placement_dir,
    "source_table": SOURCE_TABLE,
    "source_bundle_version": matched["bundle_version"],
    "placement_case_id": matched["case_id"],
    "placement_split": matched["split"],
    "placement_arm": matched["arm"],
    "expected_ref_id": expected_ref_id,
    "expected_bundle_sha256": expected_bundle_sha256 or None,
    "holdout_opened": bool(holdout_approved and matched["split"] == "holdout"),
    "app_run_id": run_id,
    "mcp_call_id": mcp_call_id,
    "citation_id": citation_id,
    "bundle_sha256": bundle_sha256,
    "trace_event_sha256": trace_event_sha256,
    "app_config_version": trace_event.get("app_config_version"),
    "mlflow_experiment_id": experiment_id,
}
dbutils.fs.put(f"{placement_dir}/producer.json", bundle_text, overwrite=False)
dbutils.fs.put(f"{placement_dir}/provenance.json", canonical(provenance), overwrite=False)
base_exit["bundle_placed"] = True
base_exit["stage"] = "placed"
base_exit["placed_by"] = placed_by

# COMMAND ----------

# Transport the App trace verbatim into the approved experiment, then read
# it back by run id and compare hashes. Any failure here leaves the placed
# bundle intact and is reported as PARTIAL, never hidden.
mlflow_state: dict = {"attempted": True}
try:
    import mlflow
    from mlflow.tracking import MlflowClient

    tags = {
        "run_id": str(run_id),
        "mcp_call_id": str(mcp_call_id),
        "citation_id": str(citation_id or ""),
        "case_id": str(matched["case_id"]),
        "split": str(matched["split"]),
        "arm": str(matched["arm"]),
        "ref_id": str(ref_id or ""),
    }
    with mlflow.start_run(
        experiment_id=experiment_id, run_name=f"producer-{run_id}", tags=tags
    ) as active:
        mlflow_run_id = active.info.run_id
        mlflow.log_text(trace_text, "producer-trace-event.json")

    client = MlflowClient()
    raw_tags = getattr(client.get_run(mlflow_run_id).data, "tags", None) or {}
    try:
        stored_tags = dict(raw_tags)
    except (TypeError, ValueError):
        stored_tags = {tag.key: tag.value for tag in raw_tags}
    scratch = Path(tempfile.mkdtemp(prefix="producer-trace-"))
    downloaded = client.download_artifacts(
        mlflow_run_id, "producer-trace-event.json", dst_path=str(scratch)
    )
    readback_text = Path(downloaded).read_text(encoding="utf-8")
    mlflow_state.update(
        {
            "run_id": mlflow_run_id,
            "tags_match": all(str(stored_tags.get(k)) == v for k, v in tags.items()),
            "artifact_sha_matches": digest(readback_text) == trace_event_sha256,
        }
    )
    try:
        found = client.search_traces(
            experiment_ids=[experiment_id],
            filter_string=f"tags.run_id = '{run_id}'",
        )
        mlflow_state["search_traces_found"] = len(list(found))
    except Exception:
        mlflow_state["search_traces_found"] = None
    base_exit["mlflow_readback"] = bool(
        mlflow_state["tags_match"] and mlflow_state["artifact_sha_matches"]
    )
except Exception as error:  # closed label only
    mlflow_state["error_class"] = type(error).__name__

base_exit["mlflow"] = mlflow_state
if base_exit["bundle_placed"] and base_exit["mlflow_readback"]:
    base_exit["status"] = "PASS"
    base_exit["stage"] = "complete"
elif base_exit["bundle_placed"]:
    base_exit["status"] = "PARTIAL"
    base_exit["stage"] = "mlflow_readback_failed"
exit_with(base_exit)
