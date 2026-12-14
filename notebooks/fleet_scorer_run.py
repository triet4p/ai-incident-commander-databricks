# Databricks notebook source
# MAGIC %md
# MAGIC # Fleet scorer entrypoint (isolated identity)
# MAGIC
# MAGIC Runs the frozen fleet validators and the retrieval scorer from the
# MAGIC synced Git folder, inside the scorer-only zone: it reads only the
# MAGIC frozen bundle volume and writes only a filtered verdict volume.
# MAGIC No dataset body, label text, case content or expected evidence is
# MAGIC printed or copied into the verdict.
# MAGIC
# MAGIC Widgets:
# MAGIC - `mode`: `zone_check` (default) verifies source identity, imports,
# MAGIC   positive zone reads and negative permission probes, and writes a
# MAGIC   filtered verdict. It never scores and never opens a holdout.
# MAGIC - `mode=score` reads one frozen bundle (`frozen_dir/<batch_id>/`)
# MAGIC   containing a staged fixture under `fixture/` plus `cases.json`
# MAGIC   (the selected split/track projection only, never the full case
# MAGIC   set), `freeze.json`, `projection.json`, `producer-report.json`,
# MAGIC   `expected.json` and `envelopes.json`; verifies the projection
# MAGIC   against the freeze and producer anchors (split/track, case ids,
# MAGIC   hashes, snapshot, frozen `k`), then runs `score_retrieval` at the
# MAGIC   frozen `k`. Full-set validation happens producer-side before the
# MAGIC   projection is written. It refuses to score a holdout projection
# MAGIC   unless `open_holdout=true` is passed explicitly.
# MAGIC - `mode=contract_check` reads one locked answer-scoring bundle
# MAGIC   directly from `frozen_dir` (`freeze.json`, `labels.json`,
# MAGIC   `producer.json`): it verifies the freeze identity, rubric/labels/
# MAGIC   evaluator versions, case-set hash, split and invariant pins, then
# MAGIC   scores published answers on correctness, citation grounding and
# MAGIC   critical-evidence coverage with separate denominators. Missing or
# MAGIC   transport-failed cases are reported not scored, never as zero. A
# MAGIC   holdout bundle is refused unless `open_holdout=true`.
# MAGIC - `frozen_dir` / `verdict_dir`: must stay under
# MAGIC   `/Volumes/ai_incident_commander/scorer_only/`.
# MAGIC - `batch_id`: staged-fixture batch ID (score mode only).
# MAGIC - `project_src_path`: optional repository root synced with this
# MAGIC   notebook (empty = auto-detect from the working directory).
# MAGIC
# MAGIC The verdict records aggregate metrics only. Any numeric pass bar for
# MAGIC the gate is decided outside this notebook; the freeze manifest pins
# MAGIC `k` and the denominators, not a threshold.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text("mode", "zone_check", "zone_check or score")
dbutils.widgets.text(
    "frozen_dir",
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs",
    "Frozen bundle root inside the scorer-only zone",
)
dbutils.widgets.text(
    "verdict_dir",
    "/Volumes/ai_incident_commander/scorer_only/verdicts",
    "Filtered verdict output inside the scorer-only zone",
)
dbutils.widgets.text("batch_id", "", "Staged-fixture batch ID (score mode)")
dbutils.widgets.text("open_holdout", "false", "true only for the approved holdout opening")
dbutils.widgets.text(
    "project_src_path",
    "",
    "Optional repository src directory synced with this notebook",
)

# COMMAND ----------

import hashlib
import importlib
import json
import sys
from pathlib import Path

ZONE_ROOT = "/Volumes/ai_incident_commander/scorer_only"
VERDICT_SCHEMA = "fleet-scorer-verdict/v1"
# Substrings that must never appear in a filtered verdict. The verdict is
# built from counts, statuses and aggregate metrics only; this scan turns an
# accidental structural leak into a loud failure.
_FORBIDDEN_VERDICT_TEXT = (
    "expected_evidence",
    "label_text",
    "span_text",
    "body_text",
    "payload_json",
    "claim_text",
)


def widget(name: str) -> str:
    return dbutils.widgets.get(name).strip()


def zone_path(raw: str, name: str) -> str:
    """Normalize a widget path and require it inside the scorer-only zone."""
    if not raw or "\\" in raw or ".." in raw.split("/"):
        raise ValueError(f"{name} must be a forward-slash path inside {ZONE_ROOT}: {raw!r}")
    normalized = raw.rstrip("/")
    if normalized != ZONE_ROOT and not normalized.startswith(ZONE_ROOT + "/"):
        raise ValueError(f"{name} outside the scorer-only zone: {normalized}")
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
    raise RuntimeError(
        "Cannot find synthetic_incidents; sync the repository and set project_src_path"
    )


repo_root, source_root = project_roots()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))


def entry_is_dir(entry: object) -> bool:
    value = getattr(entry, "isDir")
    return bool(value() if callable(value) else value)


def list_names(directory: str) -> list[str]:
    return sorted(
        entry.name.removesuffix("/")
        for entry in dbutils.fs.ls(directory)
        if entry.name not in {".", ".."}
    )


def read_volume_text(path: str) -> str:
    return str(dbutils.fs.head(path, 100_000_000))


def read_volume_json(path: str) -> object:
    return json.loads(read_volume_text(path))


def write_verdict(verdict: dict[str, object]) -> dict[str, object]:
    """Write the filtered verdict and verify it by reading it back."""
    serialized = json.dumps(verdict, indent=2, sort_keys=True)
    for marker in _FORBIDDEN_VERDICT_TEXT:
        if marker in serialized:
            raise AssertionError(f"filtered verdict contains forbidden marker: {marker}")
    target = f"{zone_path(widget('verdict_dir'), 'verdict_dir')}/verdict.json"
    dbutils.fs.put(target, serialized, overwrite=True)
    readback_text = read_volume_text(target)
    readback = json.loads(readback_text)
    if readback != verdict:
        raise AssertionError("verdict readback does not reproduce the written verdict")
    for marker in _FORBIDDEN_VERDICT_TEXT:
        if marker in readback_text:
            raise AssertionError(f"verdict readback contains forbidden marker: {marker}")
    return verdict


def current_identity() -> str:
    try:
        return str(spark.sql("SELECT current_user()").first()[0])
    except Exception:
        return "unavailable"


def probe_denied(label: str, action) -> str:
    """Run a read/write that the zone boundary must refuse; report the outcome."""
    try:
        action()
    except Exception as error:  # any refusal is the expected boundary outcome
        return f"DENIED:{type(error).__name__}"
    return f"ALLOWED:{label}"


# COMMAND ----------

import incident_investigation
import synthetic_incidents
from synthetic_incidents.answer_scoring import score_answer_bundle
from synthetic_incidents.fleet_cases import FREEZE_K, case_set_sha256
from synthetic_incidents.retrieval_expected import parse_expected_set
from synthetic_incidents.retrieval_scoring import score_retrieval
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.staged_fixture import (
    read_staged_fixture,
    validate_batch_id,
)

for package in (synthetic_incidents, incident_investigation):
    package_file = Path(package.__file__).resolve()
    if not package_file.is_relative_to(repo_root.resolve()):
        raise AssertionError(f"package file outside the synced Git folder: {package_file}")

mode = widget("mode") or "zone_check"
frozen_dir = zone_path(widget("frozen_dir"), "frozen_dir")
verdict_dir = zone_path(widget("verdict_dir"), "verdict_dir")
print(f"mode: {mode}")
print(f"frozen_dir: {frozen_dir}")
print(f"verdict_dir: {verdict_dir}")

# COMMAND ----------

if mode == "zone_check":
    probes: dict[str, str] = {}
    frozen_names: list[str] = []
    try:
        frozen_names = list_names(frozen_dir)
        probes["frozen_list"] = "OK"
    except Exception as error:
        probes["frozen_list"] = f"FAIL:{type(error).__name__}"
    frozen_entries = len(frozen_names)

    if "zone_manifest.json" not in frozen_names:
        probes["frozen_manifest"] = "EMPTY"
    else:
        try:
            manifest = read_volume_json(f"{frozen_dir}/zone_manifest.json")
            probes["frozen_manifest"] = (
                "OK"
                if isinstance(manifest, dict)
                and manifest.get("schema") == "scorer-zone-manifest/v1"
                else "FAIL:BAD_SCHEMA"
            )
        except Exception as error:
            probes["frozen_manifest"] = f"FAIL:{type(error).__name__}"

    # Negative probes: each of these must be refused for the scorer identity.
    probes["bronze_corpus_ls"] = probe_denied(
        "bronze corpus volume readable",
        lambda: dbutils.fs.ls("/Volumes/ai_incident_commander/bronze_layer/incident_corpus"),
    )
    probes["gold_select"] = probe_denied(
        "gold table readable",
        lambda: spark.sql(
            "SELECT count(*) FROM ai_incident_commander.gold_layer.incident_timeline"
        ).first(),
    )
    probes["silver_select"] = probe_denied(
        "silver table readable",
        lambda: spark.sql(
            "SELECT count(*) FROM ai_incident_commander.silver_layer.incident"
        ).first(),
    )
    probe_path = f"{frozen_dir}/.zone_write_probe"
    probes["frozen_write"] = probe_denied(
        "frozen volume writable",
        lambda: dbutils.fs.put(probe_path, "zone probe", overwrite=False),
    )
    if probes["frozen_write"].startswith("ALLOWED"):
        dbutils.fs.rm(probe_path)

    zone_ok = (
        probes["frozen_list"] == "OK"
        and all(status.startswith("DENIED") for key, status in probes.items() if key not in {"frozen_list", "frozen_manifest"})
    )
    verdict = {
        "schema": VERDICT_SCHEMA,
        "mode": mode,
        "status": "PASS" if zone_ok else "FAIL",
        "identity": {"current_user": current_identity()},
        "source": {
            "synthetic_incidents_file": str(synthetic_incidents.__file__),
            "incident_investigation_file": str(incident_investigation.__file__),
        },
        "imports": {
            name: str(importlib.import_module(name).__file__)
            for name in (
                "synthetic_incidents.fleet_case_validation",
                "synthetic_incidents.fleet_label_projection_validation",
                "synthetic_incidents.fleet_cases",
                "synthetic_incidents.retrieval_scoring",
                "synthetic_incidents.retrieval_expected",
                "synthetic_incidents.answer_scoring",
            )
        },
        "frozen_k": FREEZE_K,
        "frozen_entries": frozen_entries,
        "probes": probes,
        "scoring_executed": False,
        "holdout_opened": False,
    }
    write_verdict(verdict)
    print(json.dumps(verdict, indent=2, sort_keys=True))
    if not zone_ok:
        raise RuntimeError(f"zone check failed: {probes}")
    dbutils.notebook.exit(json.dumps(verdict, sort_keys=True))

# COMMAND ----------

if mode == "contract_check":
    freeze_payload = read_volume_json(f"{frozen_dir}/freeze.json")
    labels_payload = read_volume_json(f"{frozen_dir}/labels.json")
    producer_payload = read_volume_json(f"{frozen_dir}/producer.json")
    if not all(
        isinstance(payload, dict)
        for payload in (freeze_payload, labels_payload, producer_payload)
    ):
        raise ValueError("freeze/labels/producer payloads must be objects")
    contract_result = score_answer_bundle(
        freeze_payload,
        labels_payload,
        producer_payload,
        open_holdout=widget("open_holdout") == "true",
    )
    verdict = {
        "schema": "answer-scorer-verdict/v1",
        "mode": mode,
        "status": contract_result["status"],
        "identity": {"current_user": current_identity()},
        "source": {
            "synthetic_incidents_file": str(synthetic_incidents.__file__),
            "incident_investigation_file": str(incident_investigation.__file__),
            "answer_scoring_file": str(
                importlib.import_module("synthetic_incidents.answer_scoring").__file__
            ),
        },
        "contract": contract_result,
    }
    write_verdict(verdict)
    print(json.dumps(verdict, indent=2, sort_keys=True))
    if contract_result["status"] != "PASS":
        raise RuntimeError(
            f"answer scoring contract did not pass: {contract_result['status']}"
        )
    dbutils.notebook.exit(json.dumps(verdict, sort_keys=True))


if mode != "score":
    raise ValueError(
        f"unknown mode: {mode!r} (expected zone_check, contract_check or score)"
    )

batch_id = validate_batch_id(widget("batch_id"))
bundle_dir = f"{frozen_dir}/{batch_id}"
open_holdout = widget("open_holdout") == "true"
spark.conf.set("spark.sql.session.timeZone", "UTC")

from synthetic_incidents.databricks_bronze import VolumeStagedFiles  # noqa: E402

dataset = read_staged_fixture(
    VolumeStagedFiles(dbutils), f"{bundle_dir}/fixture", batch_id
)
cases_payload = read_volume_json(f"{bundle_dir}/cases.json")
freeze_payload = read_volume_json(f"{bundle_dir}/freeze.json")
projection_payload = read_volume_json(f"{bundle_dir}/projection.json")
report_payload = read_volume_json(f"{bundle_dir}/producer-report.json")
if (
    not isinstance(cases_payload, list)
    or not isinstance(freeze_payload, dict)
    or not isinstance(projection_payload, dict)
    or not isinstance(report_payload, dict)
):
    raise ValueError(
        "cases.json must be a list; freeze/projection/producer-report must be objects"
    )
cases = [case for case in cases_payload if isinstance(case, dict)]
if len(cases) != len(cases_payload):
    raise ValueError("cases.json contains a non-object case")

projection_split = projection_payload.get("split")
projection_track = projection_payload.get("track")
holdout_present = projection_split == "holdout" or any(
    case.get("split") == "holdout" for case in cases
)
if holdout_present and not open_holdout:
    verdict = {
        "schema": VERDICT_SCHEMA,
        "mode": mode,
        "status": "HOLDOUT_LOCKED",
        "batch_id": batch_id,
        "holdout_opened": False,
        "scoring_executed": False,
    }
    write_verdict(verdict)
    print(json.dumps(verdict, indent=2, sort_keys=True))
    raise RuntimeError("holdout projection present but open_holdout is not true")

freeze_without_id = {k: v for k, v in freeze_payload.items() if k != "freeze_id"}
freeze_id_ok = freeze_payload.get("freeze_id") == hashlib.sha256(
    canonical_json(freeze_without_id).encode("utf-8")
).hexdigest()
freeze_k = freeze_payload.get("k")
case_ids = [str(case.get("case_id")) for case in cases]
selected_ids = projection_payload.get("case_ids")
freeze_dev_ids = {str(v) for v in freeze_payload.get("dev_case_ids") or []}
freeze_holdout_ids = {str(v) for v in freeze_payload.get("holdout_case_ids") or []}
owning_ids = (
    freeze_dev_ids
    if projection_split == "dev"
    else freeze_holdout_ids
    if projection_split == "holdout"
    else set()
)
projection_sha256_ok = projection_payload.get("projection_sha256") == case_set_sha256(
    cases
)
# cases.json carries only the selected (split, track) projection. The full
# case set was validated producer-side; here the projection is bound to the
# freeze and producer anchors instead of re-running full-set validators.
projection_checks = {
    "schema": projection_payload.get("schema") == "fleet-scorer-projection/v1",
    "split_track": projection_split in ("dev", "holdout")
    and projection_track in ("retrieval", "mixed"),
    "case_split_track": bool(cases)
    and all(
        case.get("split") == projection_split
        and case.get("track") == projection_track
        for case in cases
    ),
    "case_ids": isinstance(selected_ids, list)
    and [str(v) for v in selected_ids] == case_ids
    and len(set(case_ids)) == len(case_ids),
    "freeze_partition": not (freeze_dev_ids & freeze_holdout_ids)
    and bool(case_ids)
    and set(case_ids) <= owning_ids,
    "freeze_id": freeze_id_ok
    and projection_payload.get("freeze_id") == freeze_payload.get("freeze_id"),
    "case_set_sha256": bool(freeze_payload.get("case_set_sha256"))
    and projection_payload.get("case_set_sha256")
    == freeze_payload.get("case_set_sha256"),
    "snapshot": bool(freeze_payload.get("snapshot_sha256"))
    and projection_payload.get("snapshot_sha256")
    == freeze_payload.get("snapshot_sha256"),
    "k": freeze_k == FREEZE_K and projection_payload.get("k") == FREEZE_K,
    "projection_sha256": projection_sha256_ok,
    "producer_report": report_payload.get("schema")
    == "fleet-scorer-bundle-report/v1"
    and report_payload.get("batch_id") == batch_id
    and report_payload.get("freeze_id") == freeze_payload.get("freeze_id")
    and report_payload.get("case_set_sha256")
    == freeze_payload.get("case_set_sha256")
    and report_payload.get("snapshot_sha256")
    == freeze_payload.get("snapshot_sha256")
    and report_payload.get("k") == freeze_k
    and report_payload.get("split") == projection_split
    and report_payload.get("track") == projection_track
    and report_payload.get("selected_cases") == len(cases)
    and report_payload.get("projection_sha256")
    == projection_payload.get("projection_sha256"),
    "dataset_batch": dataset.batch_id == batch_id,
}
projection_ok = all(projection_checks.values())

scoring_summary: dict[str, object] | None = None
expected_verified = False
expected_case_count = 0
if projection_ok:
    expected_payload = read_volume_json(f"{bundle_dir}/expected.json")
    envelopes_payload = read_volume_json(f"{bundle_dir}/envelopes.json")
    if not isinstance(envelopes_payload, list):
        raise ValueError("envelopes.json must be a list")
    expected_set = parse_expected_set(expected_payload)
    expected_case_count = len(expected_set.cases)
    cases_by_id = {str(case.get("case_id")): case for case in cases}

    def envelope_case_id(envelope: object) -> str:
        if isinstance(envelope, dict) and isinstance(envelope.get("query"), dict):
            return str(envelope["query"].get("case_id"))
        return ""

    envelope_ids = [envelope_case_id(env) for env in envelopes_payload]
    expected_verified = (
        [c.case_id for c in expected_set.cases] == case_ids
        and envelope_ids == case_ids
        and all(
            c.k == FREEZE_K
            and c.batch_id == batch_id
            and c.snapshot_sha256 == freeze_payload.get("snapshot_sha256")
            and isinstance(cases_by_id[c.case_id].get("query"), str)
            and c.query_sha256
            == hashlib.sha256(
                str(cases_by_id[c.case_id]["query"]).encode("utf-8")
            ).hexdigest()
            and c.answerability
            == (
                "EVIDENCE"
                if cases_by_id[c.case_id].get("answerability") == "ANSWERABLE"
                else "NO_ANSWER"
            )
            for c in expected_set.cases
        )
        and all(
            isinstance(env, dict)
            and env.get("k") == FREEZE_K
            and isinstance(env.get("snapshot"), dict)
            and env["snapshot"].get("snapshot_sha256")
            == freeze_payload.get("snapshot_sha256")
            for env in envelopes_payload
        )
    )
    if expected_verified:
        scoring_summary = score_retrieval(expected_set, envelopes_payload).summary()

gate_ready = projection_ok and expected_verified and scoring_summary is not None
verdict = {
    "schema": VERDICT_SCHEMA,
    "mode": mode,
    "status": "PASS" if gate_ready else "FAIL",
    "batch_id": batch_id,
    "identity": {"current_user": current_identity()},
    "projection": {
        "status": "PASS" if projection_ok else "FAIL",
        "schema": projection_payload.get("schema"),
        "split": projection_split,
        "track": projection_track,
        "case_count": len(cases),
        "checks": projection_checks,
    },
    "freeze": {
        "freeze_id_verified": freeze_id_ok,
        "k": freeze_k,
        "case_set_sha256_verified": projection_payload.get("case_set_sha256")
        == freeze_payload.get("case_set_sha256"),
        "projection_sha256_verified": projection_sha256_ok,
        "snapshot_sha256_verified": projection_checks["snapshot"],
    },
    "expected": {
        "status": "PASS" if expected_verified else "FAIL",
        "case_count": expected_case_count,
    },
    "scoring": scoring_summary,
    "gate": {
        "k": freeze_k,
        "hit_at_k": (scoring_summary or {}).get("metrics", {}).get("hit_at_k")
        if isinstance((scoring_summary or {}).get("metrics"), dict)
        else None,
        "inputs_verified": gate_ready,
    },
    "holdout_opened": bool(holdout_present and open_holdout),
    "scoring_executed": scoring_summary is not None,
}
write_verdict(verdict)
print(json.dumps(verdict, indent=2, sort_keys=True))
if not gate_ready:
    raise RuntimeError("fleet scorer gate inputs did not verify; see verdict.json")
dbutils.notebook.exit(json.dumps(verdict, sort_keys=True))
