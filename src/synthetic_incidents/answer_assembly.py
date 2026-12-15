"""Assemble one arm's scorer input trio from a verified lock and placement.

A producer-less holdout lock lives in its own root holding only
``freeze.json`` + ``labels.json`` + a lock provenance record, while the
placed producer bundle lives under a separate placement directory with
its own placement provenance. The scorer contract, however, consumes
all three payloads from one directory, so this module stages a third,
per-arm assembly root that copies the already-verified bytes verbatim:

- freeze/labels bytes come from the lock root and never change;
- the producer bytes come from the placement root and never change;
- a new assembly provenance record binds both source roots, every file
  digest, the recomputed freeze identity and case-set hash, and the
  exact placement key.

Assembly performs no scoring and never opens holdout. Every check --
file digests against the caller-named expectations, the producer-less
lock recomputation, the locked-bundle pin/case-set verification, and
the placement-key join across producer pins and both provenance
records -- runs before anything is written. The destination root must
not exist, each write refuses to overwrite, and every written file is
read back and hash-compared before success is reported. The runtime
identity that assembles is recorded in the provenance; it must differ
from the identity that placed the producer bundle.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Protocol

from .answer_freeze import verify_holdout_lock, verify_locked_bundle
from .serialization import canonical_json

ASSEMBLY_SCHEMA = "scorer-input-assembly-provenance/v1"
PLACEMENT_PROVENANCE_SCHEMA = "producer-placement-provenance/v1"
SPLIT = "holdout"

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


class AssemblyUnavailable(RuntimeError):
    """A closed, payload-free assembly failure carrying only a stage label."""

    def __init__(self, stage: str) -> None:
        super().__init__(stage)
        self.stage = stage


class VolumeFiles(Protocol):
    """The only storage operations assembly needs from the runtime."""

    def read_text(self, path: str) -> str:
        """Return the exact text stored at ``path``."""
        ...

    def exists(self, path: str) -> bool:
        """Return True when ``path`` (file or directory) is present."""
        ...

    def mkdirs(self, path: str) -> None:
        """Create ``path`` and any missing parents."""
        ...

    def put_no_overwrite(self, path: str, text: str) -> None:
        """Store ``text`` at ``path``, failing rather than overwriting."""
        ...


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _expected_text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _parse_object(text: str) -> dict[str, object]:
    try:
        payload = json.loads(text)
    except Exception as error:
        raise AssemblyUnavailable("input_invalid") from error
    if not isinstance(payload, dict):
        raise AssemblyUnavailable("input_invalid")
    return payload


def _read(files: VolumeFiles, path: str) -> str:
    try:
        return files.read_text(path)
    except AssemblyUnavailable:
        raise
    except Exception as error:
        raise AssemblyUnavailable("input_unreadable") from error


def _check_roots(lock_root: str, placement_root: str, assembly_root: str) -> None:
    roots = (lock_root, placement_root, assembly_root)
    for root in roots:
        if not root or "\\" in root or ".." in root.split("/"):
            raise AssemblyUnavailable("params_invalid")
    if len(set(roots)) != len(roots):
        raise AssemblyUnavailable("params_invalid")
    for source in (lock_root, placement_root):
        if assembly_root.startswith(source + "/"):
            raise AssemblyUnavailable("params_invalid")


def assemble_scorer_input(
    *,
    files: VolumeFiles,
    lock_root: str,
    placement_root: str,
    assembly_root: str,
    expected_arm: str,
    expected_case_id: str,
    expected_run_id: str,
    expected_citation_id: str,
    expected_ref_id: str,
    expected_bundle_sha256: str,
    expected_freeze_sha256: str,
    expected_labels_sha256: str,
    expected_freeze_id: str,
    expected_case_set_sha256: str,
    assembled_by: str,
    assembled_at_utc: str,
    expected_mcp_call_id: str = "",
) -> dict[str, object]:
    """Stage freeze/labels/producer for one arm into a new assembly root.

    The caller names the exact placement key (case/split/arm/run/call/
    citation/ref) and the expected digests of the lock files, the
    producer file, the freeze identity and the case-set hash. Any
    drift in a digest, pin, case set or key part refuses the assembly
    before a single byte is written. On success the verbatim source
    bytes plus the dual-source provenance record are in the new root,
    each verified by readback hash, and a body-free summary (identifiers,
    digests, check booleans) is returned. No scoring is executed and
    holdout is not opened here; scoring remains a separate, later act.
    """
    arm = _expected_text(expected_arm)
    case_id = _expected_text(expected_case_id)
    run_id = _expected_text(expected_run_id)
    call_id = _expected_text(expected_mcp_call_id)
    citation_id = _expected_text(expected_citation_id)
    ref_id = _expected_text(expected_ref_id)
    bundle_file_sha = _expected_text(expected_bundle_sha256)
    freeze_file_sha = _expected_text(expected_freeze_sha256)
    labels_file_sha = _expected_text(expected_labels_sha256)
    freeze_id = _expected_text(expected_freeze_id)
    case_set_sha = _expected_text(expected_case_set_sha256)
    assembler = _expected_text(assembled_by)
    assembled_at = _expected_text(assembled_at_utc)
    _check_roots(lock_root, placement_root, assembly_root)
    required = (
        arm,
        case_id,
        run_id,
        citation_id,
        ref_id,
        bundle_file_sha,
        freeze_file_sha,
        labels_file_sha,
        freeze_id,
        case_set_sha,
        assembler,
        assembled_at,
    )
    if not all(required):
        raise AssemblyUnavailable("params_invalid")
    for digest in (bundle_file_sha, freeze_file_sha, labels_file_sha, freeze_id, case_set_sha):
        if not _DIGEST_RE.fullmatch(digest):
            raise AssemblyUnavailable("params_invalid")
    if arm != "direct" and not call_id:
        raise AssemblyUnavailable("params_invalid")

    # Verbatim source bytes: digests are judged on the stored bytes, the
    # payload checks on the parsed objects. Nothing is re-serialized.
    freeze_text = _read(files, f"{lock_root}/freeze.json")
    labels_text = _read(files, f"{lock_root}/labels.json")
    lock_provenance_text = _read(files, f"{lock_root}/provenance.json")
    producer_text = _read(files, f"{placement_root}/producer.json")
    placement_provenance_text = _read(files, f"{placement_root}/provenance.json")
    freeze = _parse_object(freeze_text)
    labels = _parse_object(labels_text)
    lock_provenance = _parse_object(lock_provenance_text)
    producer = _parse_object(producer_text)
    placement_provenance = _parse_object(placement_provenance_text)

    file_sha = {
        "freeze": _sha256_text(freeze_text),
        "labels": _sha256_text(labels_text),
        "lock_provenance": _sha256_text(lock_provenance_text),
        "producer": _sha256_text(producer_text),
        "placement_provenance": _sha256_text(placement_provenance_text),
    }
    if (
        file_sha["freeze"] != freeze_file_sha
        or file_sha["labels"] != labels_file_sha
        or file_sha["producer"] != bundle_file_sha
    ):
        raise AssemblyUnavailable("digest_mismatch")

    # Lock side: the producer-less holdout lock must recompute cleanly
    # and its provenance must bind the same freeze/case set still closed.
    lock_result = verify_holdout_lock(freeze=freeze, labels=labels)
    intended_arms = lock_provenance.get("candidate_arms_intended")
    if not (
        lock_provenance.get("split") == SPLIT
        and lock_provenance.get("case_id") == case_id
        and lock_provenance.get("freeze_id") == freeze_id
        and lock_provenance.get("case_set_sha256") == case_set_sha
        and lock_provenance.get("labels_version") == freeze.get("labels_version")
        and lock_provenance.get("producer") is None
        and lock_provenance.get("holdout_opened") is False
        and lock_provenance.get("scoring_executed") is False
        and isinstance(intended_arms, list)
        and intended_arms
        and all(isinstance(item, str) and item for item in intended_arms)
    ):
        raise AssemblyUnavailable("lock_mismatch")
    if arm not in intended_arms:
        raise AssemblyUnavailable("lock_mismatch")
    if (
        not lock_result["passed"]
        or lock_result["digests"]["freeze_id"] != freeze_id
        or lock_result["digests"]["case_set_sha256"] != case_set_sha
        or freeze.get("freeze_id") != freeze_id
    ):
        raise AssemblyUnavailable("lock_mismatch")

    # Producer side: pins, case set, claims and arm mode must match the
    # locked freeze/labels exactly (the locked-bundle verifier recomputes
    # every binding without scoring).
    bundle_result = verify_locked_bundle(
        freeze=freeze,
        labels=labels,
        producers={arm: producer},
        expected_split=SPLIT,
    )
    if not bundle_result["passed"]:
        raise AssemblyUnavailable("pin_mismatch")
    cases = producer.get("cases")
    if not isinstance(cases, list) or len(cases) != 1 or not isinstance(cases[0], dict):
        raise AssemblyUnavailable("pin_mismatch")
    case = cases[0]
    pins = case.get("pins") if isinstance(case.get("pins"), dict) else {}
    grants = case.get("grants") if isinstance(case.get("grants"), dict) else {}

    # Exact placement key: the caller-named key must agree with the
    # producer pins and with the placement provenance recorded when the
    # bundle was staged (that step already joined run/call/citation/ref
    # against the trace; assembly re-binds those recorded keys).
    producer_canonical_sha = _sha256_text(canonical_json(producer))
    placed_call = pins.get("mcp_call_id")
    if not (
        placement_provenance.get("schema") == PLACEMENT_PROVENANCE_SCHEMA
        and placement_provenance.get("placement_case_id") == case_id
        and placement_provenance.get("placement_split") == SPLIT
        and placement_provenance.get("placement_arm") == arm
        and placement_provenance.get("app_run_id") == run_id
        and placement_provenance.get("citation_id") == citation_id
        and placement_provenance.get("expected_ref_id") == ref_id
        and placement_provenance.get("bundle_sha256") == producer_canonical_sha
        and case.get("case_id") == case_id
        and pins.get("run_id") == run_id
        and pins.get("mode") == arm
        and citation_id in grants
        and (not call_id or call_id == placed_call)
        and placement_provenance.get("mcp_call_id") == placed_call
        and (arm == "direct" or (isinstance(placed_call, str) and placed_call))
    ):
        raise AssemblyUnavailable("key_mismatch")
    placed_by = placement_provenance.get("placed_by")
    if isinstance(placed_by, str) and placed_by and placed_by == assembler:
        raise AssemblyUnavailable("identity_not_distinct")

    # Destination: a fresh root only, decided before any write.
    try:
        destination_present = files.exists(assembly_root)
    except Exception as error:
        raise AssemblyUnavailable("write_failed") from error
    if destination_present:
        raise AssemblyUnavailable("destination_exists")

    provenance: dict[str, object] = {
        "schema": ASSEMBLY_SCHEMA,
        "assembled_by": assembler,
        "assembled_at_utc": assembled_at,
        "arm": arm,
        "case_id": case_id,
        "split": SPLIT,
        "lock_root": lock_root,
        "placement_root": placement_root,
        "assembly_root": assembly_root,
        "freeze_id": freeze_id,
        "case_set_sha256": case_set_sha,
        "labels_version": freeze.get("labels_version"),
        "file_sha256": file_sha,
        "producer_canonical_sha256": producer_canonical_sha,
        "placement_key": {
            "run_id": run_id,
            "mcp_call_id": placed_call,
            "citation_id": citation_id,
            "ref_id": ref_id,
            "bundle_sha256": placement_provenance.get("bundle_sha256"),
            "placed_by": placed_by,
        },
        "checks": {
            "holdout_lock": lock_result["checks"],
            "locked_bundle": bundle_result["checks"],
        },
        "holdout_opened": False,
        "scoring_executed": False,
    }
    provenance_text = canonical_json(provenance)

    staged: dict[str, str] = {
        f"{assembly_root}/freeze.json": freeze_text,
        f"{assembly_root}/labels.json": labels_text,
        f"{assembly_root}/producer.json": producer_text,
        f"{assembly_root}/provenance.json": provenance_text,
    }
    try:
        files.mkdirs(assembly_root)
        for path, text in staged.items():
            files.put_no_overwrite(path, text)
    except FileExistsError as error:
        raise AssemblyUnavailable("destination_exists") from error
    except AssemblyUnavailable:
        raise
    except Exception as error:
        raise AssemblyUnavailable("write_failed") from error

    # Readback: stored bytes must hash to the verified source digests.
    # A read failure in this phase is a readback failure, not an input
    # failure: the sources were already read and verified successfully.
    readback_sha: dict[str, str] = {}
    for path, text in staged.items():
        name = path.rsplit("/", 1)[-1]
        try:
            stored = _read(files, path)
        except AssemblyUnavailable as error:
            raise AssemblyUnavailable("readback_mismatch") from error
        if stored != text:
            raise AssemblyUnavailable("readback_mismatch")
        readback_sha[name.removesuffix(".json")] = _sha256_text(stored)
    expected_readback = {
        "freeze": file_sha["freeze"],
        "labels": file_sha["labels"],
        "producer": file_sha["producer"],
        "provenance": _sha256_text(provenance_text),
    }
    if readback_sha != expected_readback:
        raise AssemblyUnavailable("readback_mismatch")

    return {
        "status": "PASS",
        "stage": "assembled",
        "arm": arm,
        "case_id": case_id,
        "split": SPLIT,
        "freeze_id": freeze_id,
        "case_set_sha256": case_set_sha,
        "assembly_root": assembly_root,
        "lock_root": lock_root,
        "placement_root": placement_root,
        "assembled_by": assembler,
        "file_sha256": {**file_sha, "assembly_provenance": expected_readback["provenance"]},
        "producer_canonical_sha256": producer_canonical_sha,
        "checks": {
            "holdout_lock_passed": bool(lock_result["passed"]),
            "locked_bundle_passed": bool(bundle_result["passed"]),
        },
        "holdout_opened": False,
        "scoring_executed": False,
    }
