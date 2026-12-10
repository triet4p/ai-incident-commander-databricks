"""Public facade for local structural fixture validation.

``validate_fleet_dataset`` gates the generated fleet-v2 batch and
``validate_v1_dataset`` gates each measured v1 walkthrough fixture;
``validate_all_fixtures`` merges both scopes into one body-free report.
The fleet checks live in ``fleet_structural_checks`` and
``fleet_content_checks``; report types live in ``validation_report``.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from decimal import Decimal

from .config import CONTRACT_VERSION, GENERATOR_VERSION
from .fleet_content_checks import validate_fleet_dataset
from .generator import generate_dataset, logical_sha256_for
from .models import SyntheticDataset
from .retrieval_snapshot import GOLD_MANIFEST_SPEC
from .silver_contracts import SilverPlan
from .validation_report import (
    V1_PINNED_IDENTITIES,
    CheckResult,
    ValidationReport,
    _check,
    _silver_or_error,
    merge_reports,
)

__all__ = [
    "CheckResult",
    "ValidationReport",
    "merge_reports",
    "validate_all_fixtures",
    "validate_fleet_dataset",
    "validate_v1_dataset",
]

def validate_v1_dataset(
    dataset: SyntheticDataset,
    *,
    silver_plan: SilverPlan | None = None,
    check_determinism: bool = True,
) -> ValidationReport:
    """Validate one v1 walkthrough fixture against its measured identity."""
    scenario = str(dataset.config.scenario)
    pinned = V1_PINNED_IDENTITIES.get(scenario)
    identity_failures: list[str] = []
    if pinned is None:
        identity_failures.append(f"unknown_v1_scenario:{scenario}")
        expected_batch = expected_logical = ""
        expected_counts: Mapping[str, int] = {}
    else:
        expected_batch, expected_logical, expected_counts = pinned
    if dataset.batch_id != expected_batch:
        identity_failures.append(f"batch_id={dataset.batch_id} expected={expected_batch}")
    if dataset.logical_sha256 != expected_logical:
        identity_failures.append("logical_sha256_mismatch")
    if dataset.logical_sha256 != logical_sha256_for(
        dataset.config, dataset.batch_id, dataset.records
    ):
        identity_failures.append("logical_sha256_not_recomputed_from_records")
    received = Counter(record.source_name for record in dataset.records)
    for name, expected in expected_counts.items():
        if received.get(name, 0) != expected:
            identity_failures.append(f"{name}_received={received.get(name, 0)} expected={expected}")
    if check_determinism and pinned is not None:
        regenerated = generate_dataset(dataset.config)
        if regenerated.logical_sha256 != expected_logical:
            identity_failures.append("regenerated_logical_sha256_mismatch")

    plan = silver_plan
    silver_error: str | None = None
    if plan is None:
        plan, silver_error = _silver_or_error(dataset)
    silver_failures: list[str] = []
    if plan is None:
        silver_failures.append(f"silver_plan_unavailable:{silver_error}")
    else:
        if plan.status != "SILVER_COMPLETE" or plan.quarantine_rows:
            silver_failures.append(f"status={plan.status} quarantined={len(plan.quarantine_rows)}")
        silver_counts = Counter(str(row.values["source_name"]) for row in plan.normalized_rows)
        for name, expected in expected_counts.items():
            if silver_counts.get(name, 0) != expected:
                silver_failures.append(f"{name}_silver={silver_counts.get(name, 0)} expected={expected}")
        bronze_metrics = {
            record.source_record_id: record.payload
            for record in dataset.records
            if record.source_name == "metric_sample"
        }
        for row in plan.normalized_rows:
            if row.table_name != "metric_sample":
                continue
            values = row.values
            bronze = bronze_metrics.get(str(values["source_record_id"]))
            if bronze is None:
                silver_failures.append(f"unknown_metric:{values['source_record_id']}")
                continue
            if bronze.get("measurement_unit") == "s":
                silver_failures.append("v1_seconds_payload_present")
            if values["measurement_unit"] != bronze.get("measurement_unit"):
                silver_failures.append(f"metric_unit_drift:{values['source_record_id']}")
            if values["measurement_value"] != Decimal(str(bronze.get("measurement_value"))):
                silver_failures.append(f"metric_value_drift:{values['source_record_id']}")
    version_failures: list[str] = []
    if CONTRACT_VERSION != "1.0.0" or GENERATOR_VERSION != "1.0.0":
        version_failures.append("contract_or_generator_version_changed")
    manifest_columns = [column.name for column in GOLD_MANIFEST_SPEC.columns]
    if len(manifest_columns) != 20 or manifest_columns.count("ingested_at_utc") != 1:
        version_failures.append(f"manifest_columns={len(manifest_columns)} expected=20")
    checks = (
        _check(
            "v1_identity", identity_failures, "pinned v1 batch/logical/counts",
            f"batch={dataset.batch_id} records={len(dataset.records)}", len(dataset.records),
        ),
        _check(
            "v1_silver_read", silver_failures, "SILVER_COMPLETE with exact counts and metric pass-through",
            f"valid={len(plan.normalized_rows) if plan else 0}", len(dataset.records),
        ),
        _check(
            "v1_schema_version_fingerprint", version_failures,
            "versions 1.0.0 and 20-column manifest (19 fingerprint fields)",
            f"contract={CONTRACT_VERSION} generator={GENERATOR_VERSION} manifest_columns={len(manifest_columns)}",
            20,
        ),
    )
    return ValidationReport(
        scope=f"v1:{scenario}",
        checks=checks,
        counts={
            "raw_records": len(dataset.records),
            "valid_silver_records": len(plan.normalized_rows) if plan else 0,
            "quarantined_records": len(plan.quarantine_rows) if plan else 0,
        },
        batch_id=dataset.batch_id,
        logical_sha256=dataset.logical_sha256,
    )




def validate_all_fixtures(
    *,
    fleet_dataset: SyntheticDataset | None = None,
    v1_datasets: Sequence[SyntheticDataset] = (),
    check_determinism: bool = True,
) -> ValidationReport:
    """Validate the fleet batch plus any supplied v1 fixtures in one report."""
    reports: list[ValidationReport] = []
    if fleet_dataset is not None:
        reports.append(
            validate_fleet_dataset(fleet_dataset, check_determinism=check_determinism)
        )
    for dataset in v1_datasets:
        reports.append(
            validate_v1_dataset(dataset, check_determinism=check_determinism)
        )
    return merge_reports("v1+v2" if v1_datasets else "fleet-v2", reports)
