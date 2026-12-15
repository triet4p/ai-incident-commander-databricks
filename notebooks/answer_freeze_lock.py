# Databricks notebook source
# MAGIC %md
# MAGIC # Answer freeze lock (trusted setup) and readback verify (scorer)
# MAGIC
# MAGIC Two modes, one versioned path:
# MAGIC - `lock` (trusted-setup identity): reads the already-placed per-arm
# MAGIC   producer bundles by exact directory, derives labels from one
# MAGIC   pinned Gold fact row on Databricks (fact/as-of/window only, never
# MAGIC   from a candidate answer), builds the freeze over the invariant
# MAGIC   pins the placed bundles share, and writes a new append-only
# MAGIC   bundle directory per arm (`freeze.json` + `labels.json` +
# MAGIC   verbatim `producer.json` + `provenance.json`). Existing files are
# MAGIC   never overwritten.
# MAGIC - `verify` (scorer identity): reads the locked bundles back and
# MAGIC   recomputes every digest/binding (freeze id, case-set hash, file
# MAGIC   hashes, pin equality, split/isolation). It executes no scoring
# MAGIC   and never opens holdout; a directory listing alone is not this
# MAGIC   check.
# MAGIC
# MAGIC The notebook exit is body-free: identifiers, hashes, counts and
# MAGIC assertion booleans only. Gold observation text, labels payloads and
# MAGIC producer bytes never leave the workspace.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text("mode", "verify", "lock or verify")
dbutils.widgets.text(
    "freeze_tag",
    "answer-scoring-dev-v1",
    "New bundle root tag under frozen_root (lock writes only)",
)
dbutils.widgets.text(
    "frozen_root",
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs",
    "Frozen-inputs zone root",
)
dbutils.widgets.text("direct_producer_dir", "", "Placed direct bundle directory")
dbutils.widgets.text(
    "on_demand_producer_dir", "", "Placed on-demand bundle directory"
)
dbutils.widgets.text("expected_case_id", "", "Pinned dev case_id (lock)")
dbutils.widgets.text("expected_evidence_id", "", "Pinned Gold evidence_id (lock)")
dbutils.widgets.text("expected_batch_id", "", "Pinned source batch_id (lock)")
dbutils.widgets.text("expected_window_start_utc", "", "Pinned window start (lock)")
dbutils.widgets.text(
    "expected_window_end_exclusive_utc", "", "Pinned window end exclusive (lock)"
)
dbutils.widgets.text("labels_version", "labels-answer-dev-v1", "Labels version to lock")
dbutils.widgets.text("expected_split", "dev", "Only dev is approved on this path")
dbutils.widgets.text("open_holdout", "false", "Must stay false on this path")
dbutils.widgets.text("expected_direct_bundle_sha256", "", "Placed direct producer sha256")
dbutils.widgets.text(
    "expected_on_demand_bundle_sha256", "", "Placed on-demand producer sha256"
)
dbutils.widgets.text("expected_freeze_sha256", "", "Locked freeze.json file sha256 (verify)")
dbutils.widgets.text("expected_labels_sha256", "", "Locked labels.json file sha256 (verify)")
dbutils.widgets.text("project_src_path", "", "Repository root in the Git folder")

# COMMAND ----------

import hashlib
import json
import re
import sys
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only/frozen_inputs"
_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ARMS = ("direct", "on-demand")


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def zone_dir(raw: str, name: str) -> str:
    if not raw or "\\" in raw or ".." in raw.split("/"):
        raise ValueError(f"{name} must be a forward-slash zone path")
    normalized = raw.rstrip("/")
    if normalized != ZONE_ROOT and not normalized.startswith(ZONE_ROOT + "/"):
        raise ValueError(f"{name} outside the frozen-inputs zone")
    return normalized


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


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


def read_text(path: str) -> str:
    return str(dbutils.fs.head(path, 100_000_000))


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


repo_root, source_root = project_roots()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

from synthetic_incidents import answer_freeze  # noqa: E402
from synthetic_incidents.answer_freeze import (  # noqa: E402
    AnswerFreezeError,
    build_freeze,
    build_labels_bundle,
    build_labels_case,
    common_invariant_pins,
    format_utc_z,
    parse_utc,
    verify_locked_bundle,
)
from synthetic_incidents.serialization import canonical_json  # noqa: E402

module_file = Path(answer_freeze.__file__).resolve()
if not module_file.is_relative_to(repo_root.resolve()):
    raise AssertionError("answer_freeze module outside the synced Git folder")

# COMMAND ----------

mode = widget("mode") or "verify"
freeze_tag = widget("freeze_tag")
frozen_root = zone_dir(widget("frozen_root"), "frozen_root")
split = widget("expected_split") or "dev"
labels_version = widget("labels_version")
base_exit: dict = {
    "status": "FAIL",
    "stage": "init",
    "mode": mode,
    "scoring_executed": False,
    "holdout_opened": False,
    "identity": {"current_user": current_identity()},
    "source": {"answer_freeze_file": str(module_file)},
}

if mode not in ("lock", "verify"):
    base_exit["stage"] = "mode_invalid"
    exit_with(base_exit)
if not _TAG_RE.fullmatch(freeze_tag) or ".." in freeze_tag:
    base_exit["stage"] = "tag_invalid"
    exit_with(base_exit)
if widget("open_holdout") == "true" or split == "holdout":
    base_exit["stage"] = "holdout_not_approved"
    exit_with(base_exit)
if split != "dev":
    base_exit["stage"] = "split_not_approved"
    exit_with(base_exit)

producer_dirs = {
    "direct": widget("direct_producer_dir"),
    "on-demand": widget("on_demand_producer_dir"),
}
if mode == "lock" and (not producer_dirs["direct"] or not producer_dirs["on-demand"]):
    base_exit["stage"] = "params_missing"
    exit_with(base_exit)
for arm, directory in producer_dirs.items():
    if directory:
        producer_dirs[arm] = zone_dir(directory, f"{arm}_producer_dir")

bundle_root = f"{frozen_root}/{freeze_tag}"

# COMMAND ----------

# Read the placed producer bundles (lock) or the locked bundles (verify).
producer_texts: dict[str, str] = {}
producers: dict[str, dict] = {}
try:
    for arm in ARMS:
        directory = (
            producer_dirs[arm] if mode == "lock" else f"{bundle_root}/{arm}"
        )
        producer_texts[arm] = read_text(f"{directory}/producer.json")
        producers[arm] = json.loads(producer_texts[arm])
except Exception as error:  # closed label only; no payload text leaves
    base_exit["stage"] = "producer_read_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

producer_sha256 = {arm: sha256_text(text) for arm, text in producer_texts.items()}
expected_sha = {
    "direct": widget("expected_direct_bundle_sha256"),
    "on-demand": widget("expected_on_demand_bundle_sha256"),
}
producer_hash_ok = all(
    not expected_sha[arm] or expected_sha[arm] == producer_sha256[arm]
    for arm in ARMS
)
base_exit["producer_sha256"] = producer_sha256
if not producer_hash_ok:
    base_exit["stage"] = "producer_hash_mismatch"
    exit_with(base_exit)

# COMMAND ----------

if mode == "verify":
    locked: dict[str, dict[str, str]] = {}
    try:
        for arm in ARMS:
            locked[arm] = {
                "freeze": read_text(f"{bundle_root}/{arm}/freeze.json"),
                "labels": read_text(f"{bundle_root}/{arm}/labels.json"),
            }
    except Exception as error:
        base_exit["stage"] = "locked_read_failed"
        base_exit["error_class"] = type(error).__name__
        exit_with(base_exit)
    freeze = json.loads(locked["direct"]["freeze"])
    labels = json.loads(locked["direct"]["labels"])
    file_sha256 = {
        "freeze": sha256_text(locked["direct"]["freeze"]),
        "labels": sha256_text(locked["direct"]["labels"]),
    }
    result = verify_locked_bundle(
        freeze=freeze, labels=labels, producers=producers, expected_split="dev"
    )
    checks = dict(result["checks"])
    checks["arm_files_identical"] = all(
        locked[arm]["freeze"] == locked["direct"]["freeze"]
        and locked[arm]["labels"] == locked["direct"]["labels"]
        for arm in ARMS
    )
    expected_freeze_sha = widget("expected_freeze_sha256")
    expected_labels_sha = widget("expected_labels_sha256")
    checks["freeze_file_sha"] = (
        not expected_freeze_sha or expected_freeze_sha == file_sha256["freeze"]
    )
    checks["labels_file_sha"] = (
        not expected_labels_sha or expected_labels_sha == file_sha256["labels"]
    )
    passed = bool(result["passed"]) and all(checks.values())
    base_exit.update(
        {
            "status": "PASS" if passed else "FAIL",
            "stage": "verified" if passed else "verify_failed",
            "checks": checks,
            "digests": {
                **result["digests"],
                "freeze_file_sha256": file_sha256["freeze"],
                "labels_file_sha256": file_sha256["labels"],
            },
            "arms": list(ARMS),
        }
    )
    exit_with(base_exit)

# COMMAND ----------

# Lock mode: derive labels from the pinned Gold fact row, then freeze.
expected_case_id = widget("expected_case_id")
expected_evidence_id = widget("expected_evidence_id")
expected_batch_id = widget("expected_batch_id")
for value in (expected_case_id, expected_evidence_id, expected_batch_id):
    if not _ID_RE.fullmatch(value):
        base_exit["stage"] = "params_invalid"
        exit_with(base_exit)

try:
    pins = common_invariant_pins(producers)
    rows = spark.sql(
        "SELECT incident_id, evidence_id, environment_id, service_id,"
        " source_batch_id, diagnostic_cutoff_utc, source_available_at_utc,"
        " event_time_utc"
        " FROM ai_incident_commander.gold_layer.incident_timeline"
        f" WHERE incident_id = '{expected_case_id}'"
        f" AND evidence_id = '{expected_evidence_id}'"
        f" AND source_batch_id = '{expected_batch_id}'"
    ).collect()
except Exception as error:
    base_exit["stage"] = "gold_read_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

if len(rows) != 1:
    base_exit["stage"] = "gold_row_not_unique"
    base_exit["gold_rows"] = len(rows)
    exit_with(base_exit)
gold = rows[0].asDict()

try:
    gold_matches = (
        gold["incident_id"] == pins["incident_id"] == expected_case_id
        and gold["environment_id"] == pins["environment_id"]
        and gold["service_id"] == pins["service_id"]
        and gold["source_batch_id"] == pins["batch_id"] == expected_batch_id
        and parse_utc(gold["diagnostic_cutoff_utc"], "gold cutoff")
        == parse_utc(pins["cutoff_utc"], "producer cutoff")
    )
    labels_case = build_labels_case(
        case_id=expected_case_id,
        split="dev",
        evidence_key=expected_evidence_id,
        available_at_utc=gold["source_available_at_utc"],
        cutoff_utc=pins["cutoff_utc"],
        event_time_utc=gold["event_time_utc"],
        window_start_utc=widget("expected_window_start_utc"),
        window_end_exclusive_utc=widget("expected_window_end_exclusive_utc"),
    )
    if not labels_case["critical_evidence"][0]["in_scope"]:
        raise AnswerFreezeError("pinned Gold fact is not in scope at cutoff")
    freeze = build_freeze(
        labels_cases=[labels_case],
        split="dev",
        labels_version=labels_version,
        pins=pins,
    )
    labels = build_labels_bundle(
        freeze_id=freeze["freeze_id"],
        labels_version=labels_version,
        split="dev",
        cases=[labels_case],
    )
    result = verify_locked_bundle(
        freeze=freeze, labels=labels, producers=producers, expected_split="dev"
    )
except Exception as error:
    base_exit["stage"] = "lock_build_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

if not gold_matches or not result["passed"]:
    base_exit["stage"] = "lock_checks_failed"
    base_exit["checks"] = result["checks"]
    base_exit["gold_matches_pins"] = bool(gold_matches)
    exit_with(base_exit)

# COMMAND ----------

# Append-only write: a pre-existing bundle root refuses the whole lock.
try:
    dbutils.fs.ls(bundle_root)
    base_exit["stage"] = "dir_exists"
    exit_with(base_exit)
except Exception:
    pass  # absent is the expected path; every put below refuses overwrite

freeze_text = canonical_json(freeze) + "\n"
labels_text = canonical_json(labels) + "\n"
file_sha256 = {
    "freeze": sha256_text(freeze_text),
    "labels": sha256_text(labels_text),
}
try:
    for arm in ARMS:
        arm_dir = f"{bundle_root}/{arm}"
        dbutils.fs.mkdirs(arm_dir)
        case = producers[arm]["cases"][0]
        provenance = {
            "arm": arm,
            "split": "dev",
            "case_id": expected_case_id,
            "source_producer_dir": producer_dirs[arm],
            "source_producer_sha256": producer_sha256[arm],
            "freeze_id": freeze["freeze_id"],
            "case_set_sha256": freeze["case_set_sha256"],
            "labels_version": labels_version,
            "run_id": case["pins"].get("run_id"),
            "mcp_call_id": case["pins"].get("mcp_call_id"),
            "gold_evidence_id": expected_evidence_id,
            "gold_available_at_utc": format_utc_z(
                gold["source_available_at_utc"], "available_at_utc"
            ),
            "locked_by": base_exit["identity"]["current_user"],
            "holdout_opened": False,
            "scoring_executed": False,
        }
        dbutils.fs.put(f"{arm_dir}/freeze.json", freeze_text, overwrite=False)
        dbutils.fs.put(f"{arm_dir}/labels.json", labels_text, overwrite=False)
        dbutils.fs.put(
            f"{arm_dir}/producer.json", producer_texts[arm], overwrite=False
        )
        dbutils.fs.put(
            f"{arm_dir}/provenance.json", canonical(provenance), overwrite=False
        )
    # Read back every written file and compare digests before reporting.
    for arm in ARMS:
        arm_dir = f"{bundle_root}/{arm}"
        if sha256_text(read_text(f"{arm_dir}/freeze.json")) != file_sha256["freeze"]:
            raise RuntimeError("freeze readback mismatch")
        if sha256_text(read_text(f"{arm_dir}/labels.json")) != file_sha256["labels"]:
            raise RuntimeError("labels readback mismatch")
        if sha256_text(read_text(f"{arm_dir}/producer.json")) != producer_sha256[arm]:
            raise RuntimeError("producer readback mismatch")
except Exception as error:
    base_exit["stage"] = "write_failed"
    base_exit["error_class"] = type(error).__name__
    exit_with(base_exit)

base_exit.update(
    {
        "status": "PASS",
        "stage": "locked",
        "checks": result["checks"],
        "digests": {
            **result["digests"],
            "freeze_file_sha256": file_sha256["freeze"],
            "labels_file_sha256": file_sha256["labels"],
        },
        "bundle_root": bundle_root,
        "arms": list(ARMS),
        "gold_matches_pins": True,
    }
)
exit_with(base_exit)
