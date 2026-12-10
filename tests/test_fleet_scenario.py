"""Structural fleet batch: topology, incidents, deployments, deadlines."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from synthetic_incidents import GeneratorConfig, generate_dataset
from synthetic_incidents.cli import main as cli_main
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION
from synthetic_incidents.fleet_scenario import (
    FLEET_DEPENDENCIES,
    FLEET_SECOND_CUTOFF_INDICES,
    FLEET_SERVICES,
    MISSING_CONDITIONS,
    fleet_has_second_cutoff,
    fleet_incident_group,
    fleet_missing_condition,
    fleet_private_labels,
    validate_fleet_topology,
)
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.service_alias import (
    SERVICE_ALIAS_INTERVALS,
    resolve_service_alias,
)
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import BronzeSourceRow
from synthetic_incidents.staged_fixture import (
    StagedFile,
    read_staged_fixture,
    write_staged_fixture,
)

BATCH_START = datetime(2030, 4, 15, tzinfo=UTC)
INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

EXPECTED_SERVICE_IDS = {
    "edge-gateway",
    "checkout-api",
    "inventory-service",
    "payments-adapter",
    "payment-provider-sim",
    "profile-service",
    "search-api",
    "notification-worker",
}

EXPECTED_DEPENDENCIES = {
    ("edge-gateway", "checkout-api"),
    ("checkout-api", "inventory-service"),
    ("checkout-api", "payments-adapter"),
    ("payments-adapter", "payment-provider-sim"),
    ("edge-gateway", "search-api"),
    ("edge-gateway", "profile-service"),
    ("checkout-api", "profile-service"),
    ("checkout-api", "search-api"),
    ("inventory-service", "notification-worker"),
    ("payments-adapter", "notification-worker"),
    ("profile-service", "search-api"),
    ("search-api", "notification-worker"),
}

EVENT_ORDER = [
    "DETECTED",
    "OPENED",
    "INVESTIGATION_STARTED",
    "NOTE",
    "MITIGATION_APPLIED",
    "RECOVERY_OBSERVED",
]

# Measured v1 identities at the default configuration (seed 42, clock
# 2030-04-15T14:20:00Z, scale 1.0): batch ID, logical hash, total raw records.
V1_PINNED = {
    "walkthrough-a": (
        "batch-d4abd05d39f9e7f9df9935da",
        "3df5c231219a6237e2f0b02008b46141f659e270e28259d64c210f052da2fc98",
        265,
    ),
    "walkthrough-b": (
        "batch-358f83f69163d956b58523b0",
        "a74572d609ac103b4e65bd8daafc1141bda723ae069fcfb3d1b3a94552acde84",
        211,
    ),
    "walkthrough-c": (
        "batch-1337fddd81c65839141dd685",
        "c211197addf51bb95144940e0a5fd85068ed1a9b794c6d5d14cd709e82702e5c",
        243,
    ),
}


def _dataset(**overrides: object) -> SyntheticDataset:
    return generate_dataset(GeneratorConfig(scenario="fleet-v2", **overrides))  # type: ignore[arg-type]


def _rows(dataset: SyntheticDataset, source_name: str) -> list[tuple[SourceRecord, dict[str, object]]]:
    return [
        (record, record.payload)
        for record in dataset.records
        if record.source_name == source_name
    ]


def _ts(payload: dict[str, object], field: str) -> datetime:
    value = payload[field]
    assert isinstance(value, str)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _incidents_by_opening(dataset: SyntheticDataset) -> list[tuple[SourceRecord, dict[str, object]]]:
    return sorted(_rows(dataset, "incident"), key=lambda pair: _ts(pair[1], "opened_at_utc"))


def _deployment_pairs(dataset: SyntheticDataset) -> list[tuple[str, str]]:
    """Extract (paired, unrelated) deployment IDs per incident in opening order."""
    grouped: dict[str, list[tuple[SourceRecord, dict[str, object]]]] = defaultdict(list)
    for record, payload in _rows(dataset, "deployment"):
        grouped[str(payload["deployment_id"])].append((record, payload))
    pairs: list[tuple[str, str]] = []
    for _record, incident in _incidents_by_opening(dataset):
        opened_at = _ts(incident, "opened_at_utc")
        paired_id = next(
            deployment_id
            for deployment_id, versions in grouped.items()
            if len(versions) == 2
            and any(
                _ts(payload, "started_at_utc") == opened_at - timedelta(minutes=10)
                for _row, payload in versions
            )
        )
        unrelated_id = next(
            deployment_id
            for deployment_id, versions in grouped.items()
            if len(versions) == 1
            and _ts(versions[0][1], "started_at_utc") == opened_at - timedelta(minutes=25)
        )
        pairs.append((paired_id, unrelated_id))
    return pairs


class _LocalFiles:
    """Filesystem view matching the notebook staged-files protocol."""

    def list(self, directory: str) -> tuple[StagedFile, ...]:
        return tuple(
            StagedFile(
                name=entry.name,
                path=str(entry),
                size_bytes=entry.stat().st_size,
                is_directory=entry.is_dir(),
            )
            for entry in Path(directory).iterdir()
        )

    def read_bytes(self, path: str, size_bytes: int) -> bytes:
        return Path(path).read_bytes()[:size_bytes]


def test_fleet_topology_is_exactly_eight_services_and_twelve_edges() -> None:
    dataset = _dataset()

    services = _rows(dataset, "service")
    assert {payload["service_id"] for _record, payload in services} == EXPECTED_SERVICE_IDS
    assert {service_id for service_id, _name in FLEET_SERVICES} == EXPECTED_SERVICE_IDS
    assert all(payload["environment_id"] == "synthetic-production" for _r, payload in services)

    dependencies = _rows(dataset, "service_dependency")
    assert {
        (payload["caller_service_id"], payload["dependency_service_id"])
        for _record, payload in dependencies
    } == EXPECTED_DEPENDENCIES
    assert {(a, b) for a, b in FLEET_DEPENDENCIES} == EXPECTED_DEPENDENCIES
    assert len(dependencies) == 12


def test_fleet_dataset_contains_structure_telemetry_corpus_and_links() -> None:
    dataset = _dataset()
    assert {record.source_name for record in dataset.records} == {
        "service",
        "service_dependency",
        "incident",
        "incident_event",
        "deployment",
        "metric_sample",
        "log_event",
        "alert_event",
        "trace_span",
        "incident_evidence_link",
        "document_version",
    }
    assert len(dataset.records) == 32_024


def test_fleet_incidents_open_on_the_fixed_grid_with_primary_cutoff() -> None:
    dataset = _dataset()
    incidents = _incidents_by_opening(dataset)
    assert len(incidents) == 24
    assert len({payload["incident_id"] for _record, payload in incidents}) == 24

    for index, (_record, payload) in enumerate(incidents):
        opened_at = BATCH_START + timedelta(hours=6, minutes=15 * index)
        assert _ts(payload, "opened_at_utc") == opened_at
        assert _ts(payload, "diagnostic_cutoff_utc") == opened_at + timedelta(minutes=5)
        assert _ts(payload, "window_start_utc") == opened_at - timedelta(minutes=30)
        assert _ts(payload, "window_end_utc") == opened_at + timedelta(minutes=60)
        assert payload["environment_id"] == "synthetic-production"
        assert payload["affected_service_id"] in EXPECTED_SERVICE_IDS


def test_fleet_incident_events_are_six_per_incident_in_contract_order() -> None:
    dataset = _dataset()
    incidents = {str(payload["incident_id"]): payload for _r, payload in _rows(dataset, "incident")}
    events_by_incident: dict[str, list[dict[str, object]]] = defaultdict(list)
    for _record, payload in _rows(dataset, "incident_event"):
        events_by_incident[str(payload["incident_id"])].append(payload)

    assert set(events_by_incident) == set(incidents)
    for incident_id, events in events_by_incident.items():
        ordered = sorted(events, key=lambda payload: _ts(payload, "event_time_utc"))
        assert [payload["event_type"] for payload in ordered] == EVENT_ORDER
        incident = incidents[incident_id]
        window_start = _ts(incident, "window_start_utc")
        window_end = _ts(incident, "window_end_utc")
        for payload in ordered:
            assert window_start <= _ts(payload, "event_time_utc") < window_end


def test_fleet_deployments_pair_rollout_and_rollback_on_one_identity() -> None:
    dataset = _dataset()
    deployments = _rows(dataset, "deployment")
    assert len(deployments) == 72
    assert Counter(payload["state"] for _r, payload in deployments) == {
        "SUCCEEDED": 48,
        "ROLLED_BACK": 24,
    }

    grouped: dict[str, list[tuple[SourceRecord, dict[str, object]]]] = defaultdict(list)
    for record, payload in deployments:
        grouped[str(payload["deployment_id"])].append((record, payload))
        # The source key is the deployment identity itself at each version.
        assert record.source_record_id == payload["deployment_id"]
        assert record.source_available_at_utc == _ts(payload, "started_at_utc")
        assert (
            _ts(payload, "completed_at_utc") - _ts(payload, "started_at_utc")
            == timedelta(minutes=2)
        )
    assert len(grouped) == 48

    paired = {
        deployment_id: versions
        for deployment_id, versions in grouped.items()
        if len(versions) == 2
    }
    unrelated = {
        deployment_id: versions
        for deployment_id, versions in grouped.items()
        if len(versions) == 1
    }
    assert len(paired) == 24
    assert len(unrelated) == 24

    incidents = _incidents_by_opening(dataset)
    for index, (_record, incident) in enumerate(incidents):
        opened_at = _ts(incident, "opened_at_utc")
        rollout = next(
            versions
            for versions in paired.values()
            if any(
                _ts(payload, "started_at_utc") == opened_at - timedelta(minutes=10)
                for _row, payload in versions
            )
        )
        by_version = {row.source_version: payload for row, payload in rollout}
        assert set(by_version) == {1, 2}
        version1 = by_version[1]
        version2 = by_version[2]
        assert version1["state"] == "SUCCEEDED"
        assert version2["state"] == "ROLLED_BACK"
        assert version1["service_id"] == incident["affected_service_id"]
        assert version2["service_id"] == version1["service_id"]
        assert version2["release_version"] == version1["release_version"]
        assert version2["environment_id"] == version1["environment_id"]
        assert _ts(version1, "started_at_utc") == opened_at - timedelta(minutes=10)
        assert _ts(version2, "started_at_utc") > _ts(version1, "completed_at_utc")
        assert _ts(version2, "started_at_utc") == opened_at + timedelta(minutes=10)

        other = next(
            versions[0][1]
            for versions in unrelated.values()
            if _ts(versions[0][1], "started_at_utc") == opened_at - timedelta(minutes=25)
        )
        assert other["state"] == "SUCCEEDED"
        assert other["service_id"] != incident["affected_service_id"]
        assert other["service_id"] in EXPECTED_SERVICE_IDS


def test_fleet_generation_is_deterministic_and_seed_sensitive() -> None:
    first = _dataset()
    second = _dataset()
    assert first.batch_id == second.batch_id
    assert first.logical_sha256 == second.logical_sha256

    other_seed = _dataset(seed=43)
    assert other_seed.batch_id != first.batch_id
    assert other_seed.logical_sha256 != first.logical_sha256
    first_ids = {str(p["incident_id"]) for _r, p in _rows(first, "incident")}
    other_ids = {str(p["incident_id"]) for _r, p in _rows(other_seed, "incident")}
    assert first_ids.isdisjoint(other_ids)


def test_fleet_batch_differs_from_v1_without_a_version_bump() -> None:
    assert CONTRACT_VERSION == "1.0.0"
    assert GENERATOR_VERSION == "1.0.0"
    fleet = _dataset()
    for scenario in ("walkthrough-a", "walkthrough-b", "walkthrough-c"):
        v1 = generate_dataset(GeneratorConfig(scenario=scenario))  # type: ignore[arg-type]
        assert fleet.batch_id != v1.batch_id
        assert fleet.config.config_sha256 != v1.config.config_sha256


def test_v1_default_identities_and_counts_are_unchanged() -> None:
    assert GeneratorConfig().scenario == "walkthrough-a"
    for scenario, (batch_id, logical_sha256, total) in V1_PINNED.items():
        dataset = generate_dataset(GeneratorConfig(scenario=scenario))  # type: ignore[arg-type]
        assert dataset.batch_id == batch_id
        assert dataset.logical_sha256 == logical_sha256
        assert len(dataset.records) == total


def test_fleet_silver_plan_counts_full_batch_with_only_orphan_quarantine() -> None:
    dataset = _dataset()
    counts = Counter(record.source_name for record in dataset.records)
    source_rows = tuple(
        BronzeSourceRow(
            batch_id=dataset.batch_id,
            source_name=record.source_name,
            source_record_id=record.source_record_id,
            source_version=record.source_version,
            payload_json=record.payload_json,
            payload_sha256=record.payload_sha256,
            ingested_at_utc=INGESTED_AT,
            contract_version=CONTRACT_VERSION,
            generator_version=GENERATOR_VERSION,
            seed=dataset.config.seed,
            received_count=counts[record.source_name],
            batch_status="BRONZE_COMPLETE",
        )
        for record in dataset.records
    )

    plan = build_silver_plan(dataset.batch_id, source_rows)
    # The 24 orphan spans are quarantined by design, so the plan status is
    # PARTIAL (quarantined selected keys) while every other row is valid.
    assert plan.status == "PARTIAL"
    assert Counter(row.table_name for row in plan.normalized_rows) == {
        "service": 8,
        "service_dependency": 12,
        "incident": 24,
        "incident_event": 144,
        "deployment": 72,
        "metric_sample": 29_592,
        "log_event": 864,
        "alert_event": 264,
        "trace_span": 240,
        "incident_evidence_link": 672,
        "document_version": 108,
    }
    assert len(plan.normalized_rows) == 32_000
    assert Counter(q.source_name for q in plan.quarantine_rows) == {"trace_span": 24}
    assert {q.rule_code for q in plan.quarantine_rows} == {"MISSING_FOREIGN_REFERENCE"}
    deployment_versions = Counter(
        row.values["source_version"]
        for row in plan.normalized_rows
        if row.table_name == "deployment"
    )
    assert deployment_versions == {1: 48, 2: 24}

def test_alias_vocabulary_resolves_to_fleet_services_and_stays_out_of_payloads() -> None:
    validate_fleet_topology()
    assert {interval.service_id for interval in SERVICE_ALIAS_INTERVALS} <= EXPECTED_SERVICE_IDS

    before_reuse = BATCH_START + timedelta(hours=5)
    at_reuse = BATCH_START + timedelta(hours=6)
    assert (
        resolve_service_alias(
            SERVICE_ALIAS_INTERVALS,
            environment_id="synthetic-production",
            alias="edge",
            effective_at_utc=before_reuse,
            cutoff_utc=before_reuse,
        )
        == "edge-gateway"
    )
    assert (
        resolve_service_alias(
            SERVICE_ALIAS_INTERVALS,
            environment_id="synthetic-production",
            alias="edge",
            effective_at_utc=at_reuse,
            cutoff_utc=at_reuse,
        )
        == "search-api"
    )

    dataset = _dataset()
    alias_strings = {interval.alias for interval in SERVICE_ALIAS_INTERVALS}
    for _record, payload in _rows(dataset, "service"):
        assert payload["service_id"] in EXPECTED_SERVICE_IDS
        assert payload["service_id"] not in alias_strings
    for _record, payload in _rows(dataset, "service_dependency"):
        assert payload["caller_service_id"] in EXPECTED_SERVICE_IDS
        assert payload["dependency_service_id"] in EXPECTED_SERVICE_IDS


def test_group_cutoff_and_missing_labels_are_exact_and_private() -> None:
    groups = [fleet_incident_group(index) for index in range(24)]
    assert Counter(groups) == {"sufficient": 8, "insufficient": 8, "noisy_resolvable": 8}

    second_cutoff = {index for index in range(24) if fleet_has_second_cutoff(index)}
    assert second_cutoff == FLEET_SECOND_CUTOFF_INDICES
    assert second_cutoff == {0, 1, 2, 3, 4, 5, 7, 8, 10, 11, 14, 17}
    assert Counter(groups[index] for index in second_cutoff) == {
        "sufficient": 2,
        "insufficient": 4,
        "noisy_resolvable": 6,
    }
    first_sufficient = [
        index for index, group in enumerate(groups) if group == "sufficient"
    ][:2]
    assert set(first_sufficient) <= second_cutoff

    insufficient = [index for index, group in enumerate(groups) if group == "insufficient"]
    assert len(insufficient) == 8
    for ordinal, index in enumerate(insufficient):
        assert fleet_missing_condition(index) == MISSING_CONDITIONS[ordinal % len(MISSING_CONDITIONS)]
    for index, group in enumerate(groups):
        if group != "insufficient":
            assert fleet_missing_condition(index) is None

    dataset = _dataset()
    forbidden = [
        "sufficient",
        "insufficient",
        "noisy_resolvable",
        "incident_group",
        "second_cutoff",
        *MISSING_CONDITIONS,
    ]
    for record in dataset.records:
        for token in forbidden:
            assert token not in record.payload_json


def test_private_labels_document_matches_the_generated_batch() -> None:
    dataset = _dataset()
    incident_ids = [
        str(payload["incident_id"]) for _record, payload in _incidents_by_opening(dataset)
    ]
    labels = fleet_private_labels(
        batch_id=dataset.batch_id,
        incident_ids=incident_ids,
        deployment_ids=_deployment_pairs(dataset),
    )

    assert labels["batch_id"] == dataset.batch_id
    assert labels["counts"] == {
        "sufficient": 8,
        "insufficient": 8,
        "noisy_resolvable": 8,
        "incidents_with_second_cutoff": 12,
        "published_gold_cutoffs": 36,
    }
    assert labels["second_cutoff_indices"] == sorted(FLEET_SECOND_CUTOFF_INDICES)

    entries = labels["incidents"]
    assert isinstance(entries, list) and len(entries) == 24
    for index, entry in enumerate(entries):
        assert isinstance(entry, dict)
        assert entry["incident_id"] == incident_ids[index]
        assert entry["incident_group"] == fleet_incident_group(index)
        cutoffs = entry["diagnostic_cutoffs_utc"]
        assert isinstance(cutoffs, list)
        assert len(cutoffs) == (2 if fleet_has_second_cutoff(index) else 1)
        if fleet_incident_group(index) == "insufficient":
            gap = entry["gap"]
            assert isinstance(gap, dict)
            assert gap["missing_condition"] == fleet_missing_condition(index)
            assert gap["assertion_plan"]
        else:
            assert entry["gap"] is None


def test_cli_generate_and_stage_fleet_round_trip(tmp_path: Path) -> None:
    generated_dir = tmp_path / "generated"
    assert (
        cli_main(
            [
                "generate",
                "--scenario",
                "fleet-v2",
                "--seed",
                "42",
                "--output-dir",
                str(generated_dir),
            ]
        )
        == 0
    )
    manifest = json.loads((generated_dir / "fixture_manifest.json").read_text(encoding="utf-8"))
    assert manifest["scenario"] == "fleet-v2"
    assert manifest["record_count"] == 32_024
    assert manifest["source_counts"] == {
        "alert_event": 264,
        "deployment": 72,
        "document_version": 108,
        "incident": 24,
        "incident_event": 144,
        "incident_evidence_link": 672,
        "log_event": 864,
        "metric_sample": 29_592,
        "service": 8,
        "service_dependency": 12,
        "trace_span": 264,
    }

    dataset = _dataset()
    staged_dir = tmp_path / dataset.batch_id
    assert write_staged_fixture(dataset, staged_dir) is not None
    staged_manifest = json.loads((staged_dir / "manifest.json").read_text(encoding="utf-8"))
    metric_files = [f for f in staged_manifest["files"] if f["source_name"] == "metric_sample"]
    assert len(metric_files) > 1
    assert all(f["size_bytes"] <= 1024 * 1024 for f in staged_manifest["files"])
    read_back = read_staged_fixture(_LocalFiles(), str(staged_dir), dataset.batch_id)
    assert read_back.records == dataset.records
    assert read_back.batch_id == dataset.batch_id
    assert read_back.logical_sha256 == dataset.logical_sha256
