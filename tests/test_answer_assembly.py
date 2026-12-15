"""Scorer-input assembly: exact-key staging of a verified trio, fail closed.

Everything here is inline synthetic data in an in-memory fake volume:
these tests prove the assembly refuses wrong keys, digests, pins and
pre-existing destinations, and writes verbatim lock/placement bytes
plus dual-source provenance into a fresh per-arm root. They never
contact Databricks, never read a real holdout, and execute no scoring.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from synthetic_incidents.answer_assembly import (
    AssemblyUnavailable,
    assemble_scorer_input,
)
from synthetic_incidents.answer_freeze import (
    build_freeze,
    build_labels_bundle,
    build_labels_case,
)
from synthetic_incidents.serialization import canonical_json

CASE_ID = "incident-testcase"
EVIDENCE = "alert-event-test"
CUTOFF_PIN = "2030-04-15T14:20:00.000+0000"
LOCK_ROOT = "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/lock-test"
PLACEMENT_ROOT = (
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/placement-test"
)
ASSEMBLY_ROOT = (
    "/Volumes/ai_incident_commander/scorer_only/frozen_inputs/assembly-test"
)
ASSEMBLER = "assembler-identity"
PLACER = "placement-identity"
RUN_ID = "run-a"
CALL_ID = "call-a"
CITATION_ID = "cite-x"
REF_ID = "ref-x"

INVARIANT_PINS = {
    "batch_id": "batch-test",
    "config_version": "incident-app-config/v2",
    "cutoff_utc": CUTOFF_PIN,
    "environment_id": "synthetic-production",
    "incident_id": CASE_ID,
    "model_adapter_config_id": "adapter-test",
    "model_id": "model-test",
    "service_id": "checkout-api",
    "step2_max_tokens": 2048,
    "tool_name": "read_incident_timeline_v2",
}


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class FakeFiles:
    """In-memory volume: dict-backed files, no-overwrite puts, fake dirs."""

    def __init__(self, files: dict[str, str] | None = None) -> None:
        self.files = dict(files or {})
        self.dirs: list[str] = []
        self.corrupt_paths: set[str] = set()

    def read_text(self, path: str) -> str:
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path]

    def exists(self, path: str) -> bool:
        return path in self.files or any(
            stored.startswith(path + "/") for stored in self.files
        )

    def mkdirs(self, path: str) -> None:
        self.dirs.append(path)

    def put_no_overwrite(self, path: str, text: str) -> None:
        if path in self.files:
            raise FileExistsError(path)
        self.files[path] = text + ("corrupt" if path in self.corrupt_paths else "")


def _producer(arm: str = "direct", run: str = RUN_ID, call: str = CALL_ID) -> dict:
    pins = {
        **INVARIANT_PINS,
        "mode": arm,
        "run_id": run,
        "mcp_run_id": f"mcp-{run}",
        "mcp_call_id": call,
    }
    return {
        "schema": "answer-producer-output/v1",
        "split": "holdout",
        "cases": [
            {
                "case_id": CASE_ID,
                "split": "holdout",
                "status": "PUBLISHED",
                "pins": pins,
                "claims": [
                    {
                        "claim_id": f"claim_{EVIDENCE}",
                        "section": "TIMELINE",
                        "citations": [
                            {"citation_id": CITATION_ID, "evidence_key": EVIDENCE}
                        ],
                    }
                ],
                "grants": {CITATION_ID: EVIDENCE},
                "delivered_evidence_keys": [EVIDENCE],
            }
        ],
    }


def _sources(producer: dict | None = None, arm: str = "direct") -> dict[str, str]:
    """Verbatim lock/placement file texts for one synthetic holdout case."""
    case = build_labels_case(
        case_id=CASE_ID,
        split="holdout",
        evidence_key=EVIDENCE,
        available_at_utc="2030-04-15 14:10:00+00:00",
        cutoff_utc="2030-04-15T14:20:00Z",
        event_time_utc="2030-04-15T14:05:00Z",
        window_start_utc="2030-04-15T13:45:00Z",
        window_end_exclusive_utc="2030-04-15T14:30:00Z",
    )
    freeze = build_freeze(
        labels_cases=[case],
        split="holdout",
        labels_version="labels-test-v1",
        pins=dict(INVARIANT_PINS),
    )
    labels = build_labels_bundle(
        freeze_id=freeze["freeze_id"],
        labels_version="labels-test-v1",
        split="holdout",
        cases=[case],
    )
    producer = producer or _producer(arm)
    lock_provenance = {
        "split": "holdout",
        "case_id": CASE_ID,
        "source_batch_id": "batch-test",
        "gold_evidence_id": EVIDENCE,
        "candidate_arms_intended": ["direct", "on-demand"],
        "freeze_id": freeze["freeze_id"],
        "case_set_sha256": freeze["case_set_sha256"],
        "labels_version": "labels-test-v1",
        "holdout_opened": False,
        "scoring_executed": False,
        "producer": None,
    }
    placement_provenance = {
        "schema": "producer-placement-provenance/v1",
        "placed_by": PLACER,
        "placement_dir": PLACEMENT_ROOT,
        "placement_case_id": CASE_ID,
        "placement_split": "holdout",
        "placement_arm": arm,
        "expected_ref_id": REF_ID,
        "app_run_id": RUN_ID,
        "mcp_call_id": CALL_ID,
        "citation_id": CITATION_ID,
        "bundle_sha256": _sha(canonical_json(producer)),
    }
    return {
        f"{LOCK_ROOT}/freeze.json": canonical_json(freeze) + "\n",
        f"{LOCK_ROOT}/labels.json": canonical_json(labels) + "\n",
        f"{LOCK_ROOT}/provenance.json": canonical_json(lock_provenance),
        f"{PLACEMENT_ROOT}/producer.json": canonical_json(producer),
        f"{PLACEMENT_ROOT}/provenance.json": canonical_json(placement_provenance),
    }


def _kwargs(files: FakeFiles, **overrides) -> dict:
    values = {
        "files": files,
        "lock_root": LOCK_ROOT,
        "placement_root": PLACEMENT_ROOT,
        "assembly_root": ASSEMBLY_ROOT,
        "expected_arm": "direct",
        "expected_case_id": CASE_ID,
        "expected_run_id": RUN_ID,
        "expected_mcp_call_id": "",
        "expected_citation_id": CITATION_ID,
        "expected_ref_id": REF_ID,
        "expected_bundle_sha256": _sha(files.files[f"{PLACEMENT_ROOT}/producer.json"]),
        "expected_freeze_sha256": _sha(files.files[f"{LOCK_ROOT}/freeze.json"]),
        "expected_labels_sha256": _sha(files.files[f"{LOCK_ROOT}/labels.json"]),
        "expected_freeze_id": json.loads(files.files[f"{LOCK_ROOT}/freeze.json"])[
            "freeze_id"
        ],
        "expected_case_set_sha256": json.loads(
            files.files[f"{LOCK_ROOT}/freeze.json"]
        )["case_set_sha256"],
        "assembled_by": ASSEMBLER,
        "assembled_at_utc": "2030-04-15T15:00:00Z",
    }
    values.update(overrides)
    return values


def _assemble(files: FakeFiles, **overrides) -> dict:
    return assemble_scorer_input(**_kwargs(files, **overrides))


def _assembly_files(files: FakeFiles) -> dict[str, str]:
    return {
        path: text
        for path, text in files.files.items()
        if path.startswith(ASSEMBLY_ROOT + "/")
    }


def test_direct_assembly_stages_verbatim_trio_with_dual_provenance():
    files = FakeFiles(_sources())
    summary = _assemble(files)

    assert summary["status"] == "PASS"
    assert summary["holdout_opened"] is False
    assert summary["scoring_executed"] is False
    staged = _assembly_files(files)
    assert set(staged) == {
        f"{ASSEMBLY_ROOT}/freeze.json",
        f"{ASSEMBLY_ROOT}/labels.json",
        f"{ASSEMBLY_ROOT}/producer.json",
        f"{ASSEMBLY_ROOT}/provenance.json",
    }
    # Source bytes are staged unchanged; lock root gains no producer file.
    for name in ("freeze.json", "labels.json"):
        assert staged[f"{ASSEMBLY_ROOT}/{name}"] == files.files[f"{LOCK_ROOT}/{name}"]
    assert (
        staged[f"{ASSEMBLY_ROOT}/producer.json"]
        == files.files[f"{PLACEMENT_ROOT}/producer.json"]
    )
    assert f"{LOCK_ROOT}/producer.json" not in files.files
    # Provenance binds both source roots and every staged digest.
    provenance = json.loads(staged[f"{ASSEMBLY_ROOT}/provenance.json"])
    assert provenance["lock_root"] == LOCK_ROOT
    assert provenance["placement_root"] == PLACEMENT_ROOT
    assert provenance["placement_key"]["run_id"] == RUN_ID
    assert provenance["freeze_id"] == summary["freeze_id"]
    assert provenance["file_sha256"]["producer"] == summary["file_sha256"]["producer"]
    assert provenance["holdout_opened"] is False
    assert provenance["scoring_executed"] is False


def test_on_demand_assembly_requires_and_binds_the_call_id():
    producer = _producer("on-demand")
    files = FakeFiles(_sources(producer, arm="on-demand"))
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(
            files,
            expected_arm="on-demand",
            expected_mcp_call_id="",
        )
    assert caught.value.stage == "params_invalid"
    assert _assembly_files(files) == {}

    summary = _assemble(files, expected_arm="on-demand", expected_mcp_call_id=CALL_ID)
    assert summary["status"] == "PASS"
    assert summary["arm"] == "on-demand"


@pytest.mark.parametrize(
    ("overrides", "stage"),
    [
        ({"expected_run_id": "run-other"}, "key_mismatch"),
        ({"expected_citation_id": "cite-other"}, "key_mismatch"),
        ({"expected_ref_id": "ref-other"}, "key_mismatch"),
        ({"expected_case_id": "incident-other"}, "lock_mismatch"),
        (
            {"expected_arm": "preload", "expected_mcp_call_id": CALL_ID},
            "lock_mismatch",
        ),
        ({"expected_bundle_sha256": "0" * 64}, "digest_mismatch"),
        ({"expected_freeze_sha256": "0" * 64}, "digest_mismatch"),
        ({"expected_labels_sha256": "0" * 64}, "digest_mismatch"),
        ({"expected_freeze_id": "0" * 64}, "lock_mismatch"),
        ({"expected_case_set_sha256": "0" * 64}, "lock_mismatch"),
    ],
)
def test_wrong_key_or_digest_is_refused_before_any_write(overrides, stage):
    files = FakeFiles(_sources())
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files, **overrides)
    assert caught.value.stage == stage
    assert _assembly_files(files) == {}


def test_pin_drift_is_refused_even_with_consistent_digests():
    # Re-hash the tampered producer everywhere so digests/keys all agree;
    # only the invariant pin comparison against the freeze can refuse it.
    producer = _producer()
    producer["cases"][0]["pins"]["tool_name"] = "read_incident_timeline_v1"
    files = FakeFiles(_sources(producer))
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)
    assert caught.value.stage == "pin_mismatch"
    assert _assembly_files(files) == {}


def test_case_set_drift_is_refused_before_any_write():
    files = FakeFiles(_sources())
    labels = json.loads(files.files[f"{LOCK_ROOT}/labels.json"])
    labels["cases"][0]["case_id"] = "incident-other"
    files.files[f"{LOCK_ROOT}/labels.json"] = canonical_json(labels) + "\n"
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)  # digests recomputed by _kwargs from stored bytes
    assert caught.value.stage == "lock_mismatch"
    assert _assembly_files(files) == {}


def test_existing_destination_is_refused_and_left_untouched():
    files = FakeFiles(_sources())
    files.files[f"{ASSEMBLY_ROOT}/freeze.json"] = "pre-existing"
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)
    assert caught.value.stage == "destination_exists"
    assert files.files[f"{ASSEMBLY_ROOT}/freeze.json"] == "pre-existing"
    assert set(_assembly_files(files)) == {f"{ASSEMBLY_ROOT}/freeze.json"}


def test_destination_appearing_at_write_time_is_refused():
    class RacingFiles(FakeFiles):
        def exists(self, path: str) -> bool:
            return False

    files = RacingFiles(_sources())
    files.files[f"{ASSEMBLY_ROOT}/freeze.json"] = "pre-existing"
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)
    assert caught.value.stage == "destination_exists"


def test_assembler_identity_must_differ_from_placement_identity():
    files = FakeFiles(_sources())
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files, assembled_by=PLACER)
    assert caught.value.stage == "identity_not_distinct"
    assert _assembly_files(files) == {}


def test_readback_corruption_is_reported_not_passed():
    files = FakeFiles(_sources())
    files.corrupt_paths = {f"{ASSEMBLY_ROOT}/producer.json"}
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)
    assert caught.value.stage == "readback_mismatch"


def test_readback_read_failure_is_readback_mismatch_not_input_error():
    class UnreadableAssemblyFiles(FakeFiles):
        def read_text(self, path: str) -> str:
            if path.startswith(ASSEMBLY_ROOT + "/"):
                raise OSError("assembly readback unavailable")
            return super().read_text(path)

    files = UnreadableAssemblyFiles(_sources())
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files)
    assert caught.value.stage == "readback_mismatch"


def test_assembly_root_inside_a_source_root_is_refused():
    files = FakeFiles(_sources())
    with pytest.raises(AssemblyUnavailable) as caught:
        _assemble(files, assembly_root=f"{LOCK_ROOT}/nested")
    assert caught.value.stage == "params_invalid"
    assert _assembly_files(files) == {}


def test_notebook_entrypoint_gates_identity_and_refuses_overwrite():
    # The notebook cannot execute locally; its safety wiring (declared
    # identity gate before any read, zone validation, no-overwrite puts,
    # no scoring entrypoint) is inspected as text, mirroring the other
    # notebook contract tests. Behavior itself is proven above.
    text = (
        Path(__file__).resolve().parents[1] / "notebooks" / "scorer_input_assembly.py"
    ).read_text(encoding="utf-8")
    assert "# Databricks notebook source" in text
    assert 'widget("expected_assembler_identity")' in text
    assert '"identity_mismatch"' in text
    assert text.index('"identity_mismatch"') < text.index("assemble_scorer_input(")
    assert "overwrite=False" in text
    assert "score_answer_bundle" not in text
    assert "contract_check" not in text
