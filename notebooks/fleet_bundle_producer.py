# Databricks notebook source
# MAGIC %md
# MAGIC # Fleet scorer bundle producer
# MAGIC
# MAGIC Builds the frozen scorer bundle for one (split, track) selection into
# MAGIC the scorer-only volume: staged fixture copy under fixture/ +
# MAGIC cases.json (selected split/track projection only; the full case set
# MAGIC is validated here and never enters the scorer-only volume) +
# MAGIC freeze.json + projection.json + expected.json + envelopes.json.
# MAGIC Envelopes come from the lexical chunk search over the verified Gold
# MAGIC snapshot (document_kinds filter scope, pool search, post-filter by
# MAGIC case service/topic scope, top-3). Writes only under the scorer-only
# MAGIC frozen_inputs volume.
# MAGIC Widgets: batch_id, manifest_version, split, track, frozen_dir,
# MAGIC project_src_path, run_tag.

# COMMAND ----------

# dbutils and spark are injected by the Databricks notebook runtime.
# ruff: noqa: F821

dbutils.widgets.text("batch_id", "batch-8399001a8aa1aa51d0e2d7ba", "Fleet batch")
dbutils.widgets.text("manifest_version", "retrieval-corpus-v2", "Gold manifest selector")
dbutils.widgets.text("split", "dev", "dev or holdout")
dbutils.widgets.text("track", "retrieval", "retrieval or mixed")
dbutils.widgets.text(
    "frozen_dir",
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs",
    "Scorer frozen bundle root",
)
dbutils.widgets.text("project_src_path", "", "Repository src directory in Git folder")
dbutils.widgets.text("run_tag", "fleet-dev-retrieval", "Run tag for envelopes/report")

# COMMAND ----------

import json
import shutil
import sys
from hashlib import sha256
from pathlib import Path


def project_source_root() -> Path:
    override = dbutils.widgets.get("project_src_path").strip()
    candidates: list[Path] = []
    if override:
        candidates.append(Path(override))
    working = Path.cwd()
    candidates.extend([working, *working.parents])
    for candidate in candidates:
        if (candidate / "synthetic_incidents" / "__init__.py").is_file():
            return candidate
        if (candidate / "src" / "synthetic_incidents" / "__init__.py").is_file():
            return candidate / "src"
    raise RuntimeError("Cannot find synthetic_incidents; set project_src_path")


source_root = project_source_root()
if str(source_root) not in sys.path:
    sys.path.insert(0, str(source_root))

# COMMAND ----------

from synthetic_incidents.databricks_bronze import VolumeStagedFiles
from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader
from synthetic_incidents.fleet_case_build import build_fleet_cases
from synthetic_incidents.fleet_case_validation import validate_fleet_cases
from synthetic_incidents.fleet_cases import case_set_sha256
from synthetic_incidents.fleet_corpus_publish import STANDARD_CHUNK_CONFIG
from synthetic_incidents.fleet_label_projection_validation import (
    validate_fleet_label_projection,
)
from synthetic_incidents.retrieval_baseline import (
    QueryScope,
    parse_utc_timestamp,
)
from synthetic_incidents.retrieval_chunking import (
    ChunkConfig,
    build_chunk_index,
    run_chunk_search,
)
from synthetic_incidents.retrieval_scoring_contract import SCORING_SCHEMA_VERSION
from synthetic_incidents.retrieval_snapshot import SnapshotSelector
from synthetic_incidents.serialization import format_utc
from synthetic_incidents.staged_fixture import (
    read_staged_fixture,
    staged_fixture_root,
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

batch_id = dbutils.widgets.get("batch_id").strip()
manifest_version = dbutils.widgets.get("manifest_version").strip()
split = dbutils.widgets.get("split").strip()
track = dbutils.widgets.get("track").strip()
frozen_root = dbutils.widgets.get("frozen_dir").strip().rstrip("/")
run_tag = dbutils.widgets.get("run_tag").strip()
assert split in ("dev", "holdout"), split
assert track in ("retrieval", "mixed"), track

# COMMAND ----------

# Dataset reconstructed from the published raw fixture on the bronze Volume.
dataset = read_staged_fixture(
    VolumeStagedFiles(dbutils), staged_fixture_root(batch_id), batch_id
)
assert dataset.batch_id == batch_id
print(
    json.dumps(
        {
            "stage": "dataset_loaded",
            "batch_id": dataset.batch_id,
            "record_count": len(dataset.records),
            "logical_sha256": dataset.logical_sha256,
        },
        sort_keys=True,
    )
)

# COMMAND ----------

cases, freeze = build_fleet_cases(dataset)
validate_fleet_cases(cases, freeze, dataset)
projection = validate_fleet_label_projection(cases, dataset, freeze)
if not projection.passed:
    failed = [c.code for c in projection.checks if not c.passed]
    raise RuntimeError(f"label projection failed: {failed}")
assert freeze["batch_id"] == batch_id, freeze["batch_id"]
assert freeze["manifest_version"] == manifest_version, freeze["manifest_version"]
print(
    json.dumps(
        {
            "stage": "cases_validated",
            "case_count": len(cases),
            "freeze_id": freeze["freeze_id"],
            "case_set_sha256": freeze["case_set_sha256"],
            "snapshot_sha256": freeze["snapshot_sha256"],
            "k": freeze["k"],
        },
        sort_keys=True,
    )
)

# COMMAND ----------

# Gold snapshot read-back: envelopes must rank over the published corpus.
reader = DatabricksSnapshotReader(spark, dbutils.fs)
snapshot = reader.read(
    SnapshotSelector(batch_id=batch_id, manifest_version=manifest_version)
)
assert snapshot.snapshot_sha256 == freeze["snapshot_sha256"], (
    snapshot.snapshot_sha256,
    freeze["snapshot_sha256"],
)
config = ChunkConfig()
assert config.unit_config_sha256 == freeze["chunk_config"]["unit_config_sha256"]
assert (
    STANDARD_CHUNK_CONFIG.unit_config_sha256 == config.unit_config_sha256
)
index = build_chunk_index(snapshot, config)
print(
    json.dumps(
        {
            "stage": "snapshot_verified",
            "documents": len(snapshot.documents),
            "unverified": len(snapshot.unverified),
            "snapshot_sha256": snapshot.snapshot_sha256,
            "chunk_config_sha256": config.unit_config_sha256,
        },
        sort_keys=True,
    )
)

# COMMAND ----------


def in_set_scope(document: dict, case: dict) -> bool:
    scope = case["scope"]
    if str(document["service_id"]) not in [str(s) for s in scope["service_ids"]]:
        return False
    topics = scope.get("topics") or []
    return not topics or str(document["topic"]) in [str(t) for t in topics]


selected = [
    c
    for c in cases
    if c["split"] == split and c["track"] == track
]
print(
    json.dumps(
        {"stage": "selected", "split": split, "track": track, "cases": len(selected)},
        sort_keys=True,
    )
)

expected_cases: list[dict[str, object]] = []
envelopes: list[dict[str, object]] = []
for case in selected:
    scope = case["scope"]
    kinds = [str(k) for k in (scope.get("document_kinds") or [])]
    filters: dict[str, object] = {"document_kinds": kinds} if kinds else {}
    as_of = format_utc(parse_utc_timestamp(str(case["cutoff_utc"]), "cutoff"))
    answerability = (
        "EVIDENCE" if case["answerability"] == "ANSWERABLE" else "NO_ANSWER"
    )
    spans = case.get("required_document_spans") or []
    evidence: list[dict[str, object]] = []
    if answerability == "EVIDENCE":
        assert spans, case["case_id"]
        for span in spans:
            evidence.append(
                {
                    "document_id": str(span["document_id"]),
                    "document_version": int(str(span["document_version"])),
                    "manifest_version": manifest_version,
                    "content_sha256": str(span["content_sha256"]),
                    "grain": "SPAN",
                    "byte_start": int(str(span["byte_start"])),
                    "byte_end": int(str(span["byte_end"])),
                    "source_record_ids": [str(span["source_record_id"])],
                    "mapping_basis": (
                        "required_document_span of the frozen fleet case; "
                        "a chunk hit must fully contain these bytes"
                    ),
                }
            )
    expected_cases.append(
        {
            "case_id": str(case["case_id"]),
            "answerability": answerability,
            "query_sha256": sha256(str(case["query"]).encode("utf-8")).hexdigest(),
            "as_of_utc": as_of,
            "validity_policy": "CURRENT_AT_AS_OF",
            "filters": filters,
            "k": 3,
            "snapshot": {
                "batch_id": batch_id,
                "manifest_version": manifest_version,
                "snapshot_sha256": snapshot.snapshot_sha256,
            },
            "expected_evidence": evidence,
        }
    )

    pool = run_chunk_search(
        snapshot,
        QueryScope(
            str(case["query"]),
            as_of,
            k=10000,
            validity_policy="CURRENT_AT_AS_OF",
            filters=filters,
        ),
        config,
        run_id=run_tag,
        index=index,
        case_id=str(case["case_id"]),
        created_at_utc=as_of,
    )
    ranked = [h for h in pool["hits"] if in_set_scope(h["document"], case)]
    top3: list[dict[str, object]] = []
    for rank, hit in enumerate(ranked[:3], start=1):
        copied = dict(hit)
        copied["rank"] = rank
        top3.append(copied)
    envelope = dict(pool)
    envelope["k"] = 3
    envelope["hits"] = top3
    envelope["status"] = "HIT" if top3 else "EMPTY"
    envelope["reason_codes"] = [] if top3 else ["NO_MATCH"]
    counts = dict(pool["counts"])
    counts["returned"] = len(top3)
    envelope["counts"] = counts
    envelopes.append(envelope)

expected_payload = {
    "schema_version": SCORING_SCHEMA_VERSION,
    "expected_set_version": f"{run_tag}-v1",
    "cases": expected_cases,
}
print(
    json.dumps(
        {
            "stage": "expected_envelopes_built",
            "expected_cases": len(expected_cases),
            "evidence_cases": sum(
                1 for c in expected_cases if c["answerability"] == "EVIDENCE"
            ),
            "no_answer_cases": sum(
                1 for c in expected_cases if c["answerability"] == "NO_ANSWER"
            ),
            "envelopes": len(envelopes),
        },
        sort_keys=True,
    )
)

# COMMAND ----------

bundle_dir = Path(f"{frozen_root}/{batch_id}")
fixture_dest = bundle_dir / "fixture"
fixture_src = Path(staged_fixture_root(batch_id))
if not (fixture_dest / "manifest.json").is_file():
    shutil.copytree(fixture_src, fixture_dest)
    print(json.dumps({"stage": "fixture_copied", "bundle": str(bundle_dir)}, sort_keys=True))


def write_json(name: str, payload: object) -> None:
    text = json.dumps(payload, indent=2, sort_keys=True)
    dbutils.fs.put(f"{bundle_dir}/{name}", text, overwrite=True)


# Only the selected (split, track) projection enters the scorer-only
# volume; the full case set stays producer-side (validated above).
projection_payload = {
    "schema": "fleet-scorer-projection/v1",
    "split": split,
    "track": track,
    "case_ids": [str(c["case_id"]) for c in selected],
    "case_count": len(selected),
    "projection_sha256": case_set_sha256(selected),
    "freeze_id": freeze["freeze_id"],
    "case_set_sha256": freeze["case_set_sha256"],
    "snapshot_sha256": snapshot.snapshot_sha256,
    "k": freeze["k"],
}
write_json("cases.json", selected)
write_json("freeze.json", freeze)
write_json("projection.json", projection_payload)
write_json("expected.json", expected_payload)
write_json("envelopes.json", envelopes)
report = {
    "schema": "fleet-scorer-bundle-report/v1",
    "batch_id": batch_id,
    "logical_sha256": dataset.logical_sha256,
    "record_count": len(dataset.records),
    "manifest_version": manifest_version,
    "freeze_id": freeze["freeze_id"],
    "case_set_sha256": freeze["case_set_sha256"],
    "projection_sha256": projection_payload["projection_sha256"],
    "snapshot_sha256": snapshot.snapshot_sha256,
    "snapshot_documents": len(snapshot.documents),
    "k": freeze["k"],
    "split": split,
    "track": track,
    "selected_cases": len(selected),
    "evidence_cases": sum(
        1 for c in expected_cases if c["answerability"] == "EVIDENCE"
    ),
    "producer_run_tag": run_tag,
}
write_json("producer-report.json", report)
print(json.dumps({"stage": "bundle_written", **report}, sort_keys=True))
dbutils.notebook.exit(json.dumps(report, sort_keys=True))
