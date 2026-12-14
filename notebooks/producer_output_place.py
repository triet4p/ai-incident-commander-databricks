# Databricks notebook source
# MAGIC %md
# MAGIC # Producer output placement (trusted setup)
# MAGIC
# MAGIC Reads the newest claim-level producer bundle row from the app-owned
# MAGIC Lakebase store **server-side** (the bundle is persisted by the App
# MAGIC under its own service principal; this notebook only reads it back
# MAGIC under the job owner's identity, minted through the SDK control
# MAGIC plane -- no bearer token is exposed to the job runtime and no
# MAGIC bundle byte transits a developer machine). The closed bundle shape
# MAGIC and its recorded sha256 are validated, then the bundle is placed
# MAGIC under the scorer-only frozen-inputs zone beside a provenance record
# MAGIC naming the source table/row and this run's runtime identity. The App
# MAGIC service principal cannot write the zone (deny by design); this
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
# MAGIC lakebase_endpoint, lakebase_database, project_src_path.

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

base_exit: dict = {
    "status": "FAIL",
    "stage": "init",
    "bundle_placed": False,
    "mlflow_readback": False,
    "source_table": SOURCE_TABLE,
}

if not _TAG_RE.fullmatch(placement_tag) or ".." in placement_tag:
    base_exit["stage"] = "tag_invalid"
    exit_with(base_exit)

try:
    store_module = load_bundle_store_module()
    connect = owner_connect_factory(endpoint_name, database)
    row = store_module.ProducerBundleStore(connect).read_latest()
except Exception as error:  # closed label only; no exception text leaves
    base_exit["stage"] = "read_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

if row is None:
    base_exit["stage"] = "no_bundle_row"
    exit_with(base_exit)

bundle_text_stored = str(row.get("bundle_json") or "")
trace_text_stored = str(row.get("trace_event_json") or "")
if not bundle_text_stored or digest(bundle_text_stored) != row.get("bundle_sha256"):
    base_exit["stage"] = "stored_sha_mismatch"
    base_exit["bundle_version"] = row.get("bundle_version")
    exit_with(base_exit)

try:
    bundle = json.loads(bundle_text_stored)
    trace_event = json.loads(trace_text_stored)
except Exception:
    base_exit["stage"] = "stored_json_invalid"
    base_exit["bundle_version"] = row.get("bundle_version")
    exit_with(base_exit)

cases = bundle.get("cases")
if (
    bundle.get("schema") != "answer-producer-output/v1"
    or bundle.get("split") != "dev"
    or not isinstance(cases, list)
    or len(cases) != 1
    or not isinstance(cases[0], dict)
):
    base_exit["stage"] = "shape_invalid"
    base_exit["bundle_version"] = row.get("bundle_version")
    exit_with(base_exit)
case = cases[0]
pins = case.get("pins") if isinstance(case.get("pins"), dict) else {}
if not isinstance(trace_event, dict):
    trace_event = {}
run_id = pins.get("run_id") or trace_event.get("run_id")
mcp_call_id = pins.get("mcp_call_id") or trace_event.get("mcp_call_id")
citation_id = trace_event.get("citation_id")
if (
    not run_id
    or run_id != trace_event.get("run_id")
    or run_id != row.get("run_id")
    or not mcp_call_id
    or mcp_call_id != trace_event.get("mcp_call_id")
    or not isinstance(case.get("claims"), list)
    or not isinstance(case.get("grants"), dict)
    or not isinstance(case.get("delivered_evidence_keys"), list)
):
    base_exit["stage"] = "join_keys_invalid"
    base_exit["bundle_version"] = row.get("bundle_version")
    exit_with(base_exit)

bundle_text = canonical(bundle)
trace_text = canonical(trace_event)
bundle_sha256 = digest(bundle_text)
trace_event_sha256 = digest(trace_text)

base_exit.update(
    {
        "stage": "read",
        "case_id": case.get("case_id"),
        "case_status": case.get("status"),
        "bundle_version": row.get("bundle_version"),
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "citation_id": citation_id,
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
    "source_bundle_version": row.get("bundle_version"),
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
