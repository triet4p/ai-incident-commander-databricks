"""Frozen fleet evaluation cases: schema, quotas, validation, and freeze.

The case set is the evaluator-private oracle for the fleet corpus batch. It
is derived entirely from already-generated records and private labels before
any baseline result exists, then frozen under one ``freeze_id``. Cases carry
no ground-truth answer text: queries name only scope vocabulary, and no case
identifier or query embeds a required value.

Quota arithmetic follows the data-targets ledger (track x group totals and
the trap matrix). Every retrieval trap splits exactly 2 dev / 2 holdout:
the sentinel, cross-reference, and near-metric traps each exist in a
second document family on the opposite split side, so no trap is confined
to one side of the family split.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from hashlib import sha256
from typing import Literal

from .fleet_corpus import FLEET_CORPUS_MANIFEST_VERSION, FLEET_CORPUS_TOPICS
from .fleet_corpus_publish import (
    STANDARD_CHUNK_CONFIG,
    materialize_fleet_chunks,
    verify_fleet_silver_documents,
)
from .models import SyntheticDataset
from .retrieval_snapshot import SnapshotSelector, read_snapshot
from .serialization import canonical_json

CASES_SCHEMA = "fleet-evaluation-cases/v1"
FREEZE_SCHEMA = "fleet-evaluation-freeze/v1"
Track = Literal["structured", "retrieval", "mixed"]
Group = Literal["sufficient", "insufficient", "noisy_resolvable"]
Split = Literal["dev", "holdout"]

TRACKS: tuple[str, ...] = ("structured", "retrieval", "mixed")
GROUPS: tuple[str, ...] = ("sufficient", "insufficient", "noisy_resolvable")

# Track x group totals (96 cases). Each cell is at least 4, so both split
# sides keep every track and group populated.
TRACK_GROUP_QUOTA: dict[str, dict[str, int]] = {
    "structured": {"sufficient": 12, "insufficient": 10, "noisy_resolvable": 10},
    "retrieval": {"sufficient": 12, "insufficient": 10, "noisy_resolvable": 18},
    "mixed": {"sufficient": 8, "insufficient": 12, "noisy_resolvable": 4},
}

# Per-side quotas: dev and holdout are exact mirrors.
SIDE_TRACK_QUOTA: dict[str, int] = {"structured": 16, "retrieval": 20, "mixed": 12}
SIDE_GROUP_QUOTA: dict[str, int] = {
    "sufficient": 16,
    "insufficient": 16,
    "noisy_resolvable": 16,
}
SIDE_TRACK_GROUP_QUOTA: dict[str, dict[str, int]] = {
    "structured": {"sufficient": 6, "insufficient": 5, "noisy_resolvable": 5},
    "retrieval": {"sufficient": 6, "insufficient": 5, "noisy_resolvable": 9},
    "mixed": {"sufficient": 4, "insufficient": 6, "noisy_resolvable": 2},
}

# Dev retrieval ANSWERABLE denominator for hit@3: 6 sufficient + 9 noisy.
DEV_RETRIEVAL_ANSWERABLE_DENOMINATOR = 15
# Dev expected-empty retrieval legs: retrieval insufficient (5) + mixed
# insufficient (6).
DEV_EXPECTED_EMPTY_DENOMINATOR = 11

# Primary-trap quotas from the ledger trap matrix:
# trap -> (total, sufficient, insufficient, noisy, dev, holdout).
# Structured traps (S) keep the ledger dev column; every retrieval trap
# (U) is exactly 2 dev / 2 holdout.
TRAP_QUOTAS: dict[str, tuple[int, int, int, int, int, int]] = {
    "S1": (5, 2, 1, 2, 3, 2),
    "S2": (5, 2, 2, 1, 3, 2),
    "S3": (6, 1, 3, 2, 3, 3),
    "S4": (5, 1, 3, 1, 2, 3),
    "S5": (5, 3, 1, 1, 3, 2),
    "S6": (5, 1, 3, 1, 2, 3),
    "S7": (4, 2, 1, 1, 2, 2),
    "S8": (4, 2, 1, 1, 2, 2),
    "S9": (5, 2, 2, 1, 2, 3),
    "S10": (4, 1, 2, 1, 2, 2),
    "S11": (4, 1, 2, 1, 2, 2),
    "S12": (4, 2, 1, 1, 2, 2),
    "U1": (4, 1, 1, 2, 2, 2),
    "U2": (4, 1, 1, 2, 2, 2),
    "U3": (4, 1, 1, 2, 2, 2),
    "U4": (4, 2, 1, 1, 2, 2),
    "U5": (4, 1, 1, 2, 2, 2),
    "U6": (4, 1, 1, 2, 2, 2),
    "U7": (4, 2, 0, 2, 2, 2),
    "U8": (4, 1, 1, 2, 2, 2),
    "U9": (4, 1, 2, 1, 2, 2),
    "U10": (4, 1, 1, 2, 2, 2),
}
# (the incident split constant is defined once, below)
MIXED_GROUP_ALLOCATION: dict[str, dict[str, int]] = {
    "S1": {"sufficient": 1, "insufficient": 0, "noisy_resolvable": 1},
    "S2": {"sufficient": 1, "insufficient": 1, "noisy_resolvable": 0},
    "S3": {"sufficient": 0, "insufficient": 2, "noisy_resolvable": 0},
    "S4": {"sufficient": 0, "insufficient": 2, "noisy_resolvable": 0},
    "S5": {"sufficient": 2, "insufficient": 0, "noisy_resolvable": 0},
    "S6": {"sufficient": 0, "insufficient": 2, "noisy_resolvable": 0},
    "S7": {"sufficient": 1, "insufficient": 1, "noisy_resolvable": 0},
    "S8": {"sufficient": 1, "insufficient": 0, "noisy_resolvable": 1},
    "S9": {"sufficient": 1, "insufficient": 1, "noisy_resolvable": 0},
    "S10": {"sufficient": 0, "insufficient": 1, "noisy_resolvable": 1},
    "S11": {"sufficient": 1, "insufficient": 1, "noisy_resolvable": 0},
    "S12": {"sufficient": 0, "insufficient": 1, "noisy_resolvable": 1},
}

# Incident split (12 dev / 12 holdout, four per group per side). The seconds
# -unit incidents (affected payments-adapter / payment-provider-sim) and the
# validity/availability pair incidents (0 and 3, both sufficient) fix the
# sufficient dev seats at {0, 3, 9, 12}; the remaining seats balance groups.
DEV_INCIDENT_INDICES: frozenset[int] = frozenset(
    {0, 3, 9, 12, 1, 4, 10, 16, 2, 5, 8, 14}
)

# Retrieval split unit is the document family (service, topic). Topic index
# 0 families go dev, topic index 1 families go holdout: eight families per
# side, one per service per side, never a family divided.
def family_split(service_id: str, topic: str) -> Split:
    """Return the split side owning one document family."""
    if topic == FLEET_CORPUS_TOPICS[service_id][0]:
        return "dev"
    return "holdout"


def incident_split(index: int) -> Split:
    """Return the split side owning one fleet incident index."""
    return "dev" if index in DEV_INCIDENT_INDICES else "holdout"


def family_id(service_id: str, topic: str) -> str:
    """Return the stable split-unit identifier of one document family."""
    return f"{service_id}|{topic}"


MISSING_CONDITIONS: frozenset[str] = frozenset(
    {
        "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF",
        "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
        "TELEMETRY_GAP",
        "TRACE_PARENT_NOT_VISIBLE",
        "DOCUMENT_SPAN_NOT_AVAILABLE",
        "IN_SCOPE_SERVICE_EVIDENCE_ABSENT",
        "SECOND_SOURCE_ABSENT",
    }
)

OBSERVATION_DISTRACTOR_REASONS: frozenset[str] = frozenset(
    {
        "UNRELATED_DEPLOYMENT",
        "MISSING_FOREIGN_REFERENCE",
        "NO_CORRELATION_ID",
        "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF",
        "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
        "TRACE_PARENT_NOT_VISIBLE",
        "SERVICE_OUT_OF_SCOPE",
        "ALIAS_NOT_EFFECTIVE_AT_CUTOFF",
    }
)

DOCUMENT_DISTRACTOR_REASONS: frozenset[str] = frozenset(
    {
        "ROLE_CONTEXT_ONLY",
        "EVIDENCE_NOT_EFFECTIVE_AT_CUTOFF",
        "EVIDENCE_NOT_AVAILABLE_AT_CUTOFF",
        "SERVICE_OUT_OF_SCOPE",
        "DISTRACTOR_BEFORE_DECISIVE_SPAN",
        "CONTEXT_BUDGET_EXCEEDED",
    }
)

FREEZE_K = 3
FREEZE_VALIDITY_POLICY = "CURRENT_AT_AS_OF"
FREEZE_TOKEN_METHOD = "bytes_div_4_ceil_v1"


class FleetCaseError(RuntimeError):
    """The fleet case set or freeze derivation violates the frozen contract."""




def case_set_sha256(cases: Sequence[Mapping[str, object]]) -> str:
    """Hash the canonical case list (order is part of the frozen identity)."""
    return sha256(canonical_json(list(cases)).encode("utf-8")).hexdigest()


def derive_corpus_freeze(dataset: SyntheticDataset) -> dict[str, object]:
    """Derive snapshot identity and chunk counts from generated records.

    Builds the Silver document rows with the local Silver plan, resolves the
    fleet corpus plan (108 files), verifies a snapshot read-back over those
    exact bytes, and materializes chunks at the pinned configuration. The
    returned snapshot hash must match the independently measured corpus
    identity; chunk coverage is measured, never used as an oracle key.
    """
    materialization = materialize_fleet_chunks(_verified_snapshot(dataset))
    snapshot = materialization.snapshot
    section_count = 0
    for document in snapshot.documents:
        section_count += document.content.count(b"\n#") + (
            1 if document.content.startswith(b"#") else 0
        )
    return {
        "batch_id": dataset.batch_id,
        "manifest_version": FLEET_CORPUS_MANIFEST_VERSION,
        "snapshot_sha256": snapshot.snapshot_sha256,
        "chunk_config": {
            **STANDARD_CHUNK_CONFIG.values,
            "unit_config_sha256": materialization.index.unit_config_sha256,
        },
        "counts": {
            "documents": len({str(d.values["document_id"]) for d in snapshot.documents}),
            "files": len(snapshot.documents),
            "sections": section_count,
            "chunks": materialization.total_chunks,
        },
    }


def _verified_snapshot(dataset: SyntheticDataset):
    """Verify the fleet snapshot from generated bytes without any store."""
    from collections import Counter

    from .silver_contracts import BronzeSourceRow
    from .config import CONTRACT_VERSION, GENERATOR_VERSION
    from .serialization import canonical_json as _canonical
    from .silver import build_silver_plan

    counts = Counter(record.source_name for record in dataset.records)
    rows = tuple(
        BronzeSourceRow(
            batch_id=dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=_canonical(record.payload),
            payload_sha256=sha256(_canonical(record.payload).encode("utf-8")).hexdigest(),
            ingested_at_utc=datetime(2030, 4, 15, tzinfo=UTC),
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in dataset.records
    )
    plan_rows = build_silver_plan(dataset.batch_id, rows).normalized_rows
    silver_documents = tuple(
        row for row in plan_rows if row.table_name == "document_version"
    )
    plan = verify_fleet_silver_documents(dataset.batch_id, silver_documents)
    bytes_by_uri = {document.uri: document.content for document in plan.documents}
    return read_snapshot(
        SnapshotSelector(dataset.batch_id, FLEET_CORPUS_MANIFEST_VERSION),
        [row.values for row in plan.manifest_rows],
        lambda uri: bytes_by_uri[uri],
    )


def build_freeze(
    dataset: SyntheticDataset, cases: Sequence[Mapping[str, object]]
) -> dict[str, object]:
    """Assemble the freeze manifest over a built case set (no result seen)."""
    derived = derive_corpus_freeze(dataset)
    dev_ids = sorted(str(case["case_id"]) for case in cases if case["split"] == "dev")
    holdout_ids = sorted(
        str(case["case_id"]) for case in cases if case["split"] == "holdout"
    )
    freeze: dict[str, object] = {
        "schema": FREEZE_SCHEMA,
        "batch_id": derived["batch_id"],
        "manifest_version": derived["manifest_version"],
        "snapshot_sha256": derived["snapshot_sha256"],
        "chunk_config": derived["chunk_config"],
        "corpus_counts": derived["counts"],
        "k": FREEZE_K,
        "validity_policy": FREEZE_VALIDITY_POLICY,
        "token_method": FREEZE_TOKEN_METHOD,
        "filters_pinned": (
            "case.scope plus case.cutoff_utc as as_of and validity_policy, "
            "passed into QueryScope unchanged; no widening at run time"
        ),
        "metrics": {
            "hit_at_k": {
                "definition": (
                    "cases with >=1 required span fully inside a top-k unit / "
                    "denominator; a span no chunk contains counts as miss"
                ),
                "denominator": DEV_RETRIEVAL_ANSWERABLE_DENOMINATOR,
                "denominator_definition": "dev retrieval ANSWERABLE (6 sufficient + 9 noisy)",
                "k": FREEZE_K,
            },
            "recall_at_k": "required spans found / required spans, per case then mean",
            "full_set_and_rate": "ANSWERABLE cases with the whole required set present",
            "empty_correct": {
                "definition": "expected-empty retrieval legs returning EMPTY",
                "denominator": DEV_EXPECTED_EMPTY_DENOMINATOR,
                "denominator_definition": "dev retrieval insuff. (5) + mixed insuff. (6)",
            },
            "partial_error": "PARTIAL and ERROR runs are reported, never counted as miss",
        },
        "dev_case_ids": dev_ids,
        "holdout_case_ids": holdout_ids,
        "case_set_sha256": case_set_sha256(cases),
        "calibration_executed": False,
        "note": "Frozen before any baseline run; unit_id not pinned.",
    }
    freeze["freeze_id"] = sha256(
        canonical_json(freeze).encode("utf-8")
    ).hexdigest()
    return freeze
