# Databricks notebook source
# MAGIC %md
# MAGIC # Producer output placement (trusted setup)
# MAGIC
# MAGIC Fetches one claim-level producer bundle from the candidate App
# MAGIC endpoint **server-side** (the bundle never transits a developer
# MAGIC machine), validates its closed shape, and places it under the
# MAGIC scorer-only frozen-inputs zone beside a provenance record written
# MAGIC from this run's own runtime identity. The App service principal
# MAGIC cannot write the zone (deny by design); this notebook is the
# MAGIC trusted-setup step that does, running from the Git folder under the
# MAGIC job owner's identity. Nothing here reads labels, verdicts or any
# MAGIC scorer-only bundle other than writing the producer side.
# MAGIC
# MAGIC The App ``trace_event`` is transported verbatim into the approved
# MAGIC MLflow experiment under tags carrying the producer run/call/citation
# MAGIC keys, then read back through the MLflow API and sha-compared with
# MAGIC the bytes received -- the join is checked by key and hash, never by
# MAGIC time proximity. The notebook exit is body-free: identifiers, hashes,
# MAGIC counts and assertion booleans only.
# MAGIC Widgets: app_url, frozen_dir, placement_tag, trace_experiment_id.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text(
    "app_url",
    "https://ai-incident-commander-app-980720428762316.aws.databricksapps.com",
    "Candidate App base URL (host pinned at deploy time)",
)
dbutils.widgets.text(
    "frozen_dir",
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/producer-pipe",
    "Producer placement root inside the scorer-only zone",
)
dbutils.widgets.text("placement_tag", "pipe-1", "Placement directory tag (new only)")
dbutils.widgets.text(
    "trace_experiment_id", "3151670112221752", "Approved MLflow experiment id"
)

# COMMAND ----------

import json
import re
import tempfile
import urllib.request
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only/frozen_inputs"
_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_MAX_BUNDLE_BYTES = 1_048_576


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


def runtime_token() -> str:
    """OAuth/bearer token of this job's runtime identity, for the App call."""
    from databricks.sdk import WorkspaceClient

    config = WorkspaceClient().config
    try:
        token = config.oauth_token()
    except Exception:
        token = getattr(config, "token", None)
    return token if isinstance(token, str) else ""


def placed_by_identity() -> str:
    """Effective identity of this placement run, read from the runtime."""
    from databricks.sdk import WorkspaceClient

    me = WorkspaceClient().current_user.me()
    return str(getattr(me, "user_name", "") or "")


def fetch_bundle(app_url: str) -> dict:
    """One bounded server-side POST to the closed producer endpoint."""
    token = runtime_token()
    if not token:
        raise RuntimeError("NO_AUTH_TOKEN")
    request = urllib.request.Request(
        app_url.rstrip("/") + "/probe/producer-output",
        data=b"{}",
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(request, timeout=180) as response:
        raw = response.read(_MAX_BUNDLE_BYTES + 1)
    if len(raw) > _MAX_BUNDLE_BYTES:
        raise RuntimeError("BUNDLE_TOO_LARGE")
    parsed = json.loads(raw.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise RuntimeError("BUNDLE_NOT_OBJECT")
    return parsed


# COMMAND ----------

app_url = widget("app_url")
frozen_root = zone_dir(widget("frozen_dir"))
placement_tag = widget("placement_tag")
experiment_id = widget("trace_experiment_id")

base_exit: dict = {
    "status": "FAIL",
    "stage": "init",
    "bundle_placed": False,
    "mlflow_readback": False,
}

if not _TAG_RE.fullmatch(placement_tag) or ".." in placement_tag:
    base_exit["stage"] = "tag_invalid"
    exit_with(base_exit)

try:
    bundle = fetch_bundle(app_url)
except Exception as error:  # closed label only; no exception text leaves
    base_exit["stage"] = "fetch_failed"
    base_exit["error_class"] = type(error).__name__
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
    exit_with(base_exit)
case = cases[0]
pins = case.get("pins") if isinstance(case.get("pins"), dict) else {}
trace_event = case.get("trace_event") if isinstance(case.get("trace_event"), dict) else {}
run_id = pins.get("run_id") or trace_event.get("run_id")
mcp_call_id = pins.get("mcp_call_id") or trace_event.get("mcp_call_id")
citation_id = trace_event.get("citation_id")
if (
    not run_id
    or run_id != trace_event.get("run_id")
    or not mcp_call_id
    or mcp_call_id != trace_event.get("mcp_call_id")
    or not isinstance(case.get("claims"), list)
    or not isinstance(case.get("grants"), dict)
    or not isinstance(case.get("delivered_evidence_keys"), list)
):
    base_exit["stage"] = "join_keys_invalid"
    exit_with(base_exit)

bundle_text = canonical(bundle)
trace_text = canonical(trace_event)
bundle_sha256 = digest(bundle_text)
trace_event_sha256 = digest(trace_text)

base_exit.update(
    {
        "stage": "fetched",
        "case_id": case.get("case_id"),
        "case_status": case.get("status"),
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

dbutils.fs.mkdirs(placement_dir)
provenance = {
    "schema": "producer-placement-provenance/v1",
    "placed_by": placed_by_identity(),
    "placed_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    "placement_dir": placement_dir,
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
base_exit["placed_by"] = provenance["placed_by"]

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
    stored_tags = client.get_run(mlflow_run_id).info.tags or {}
    scratch = Path(tempfile.mkdtemp(prefix="producer-trace-"))
    downloaded = mlflow.artifacts.download_artifacts(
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
