"""Contract tests for the v2 data semantics inside the existing read ABI."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256

import pytest

from synthetic_incidents.catalog import ENVIRONMENT_ID
from synthetic_incidents.config import (
    CONTRACT_VERSION,
    GENERATOR_VERSION,
    GeneratorConfig,
)
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SourceRecord, SyntheticDataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.service_alias import (
    ALIAS_NOT_AVAILABLE,
    ALIAS_NOT_EFFECTIVE,
    ALIAS_NOT_FOUND,
    SERVICE_ALIAS_INTERVALS,
    ServiceAliasInterval,
    ServiceAliasResolutionError,
    resolve_service_alias,
    validate_service_alias_intervals,
)
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import (
    BronzeSourceRow,
    SilverPlan,
)
from synthetic_incidents.trace_coverage import (
    TraceCoverage,
    derive_span_coverage,
    derive_trace_coverage,
)

INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
BATCH_START = datetime(2030, 4, 15, tzinfo=UTC)

# Measured v1 inventory pinned from docs/synthetic-data-targets.md section 2:
# (batch_id, logical_sha256, source_name -> raw record count). These values
# were recorded from the unmodified v1 generator, not recomputed here.
V1_PINNED: dict[str, tuple[str, str, dict[str, int]]] = {
    "walkthrough-a": (
        "batch-d4abd05d39f9e7f9df9935da",
        "3df5c231219a6237e2f0b02008b46141f659e270e28259d64c210f052da2fc98",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 5,
            "incident_evidence_link": 132,
            "deployment": 2,
            "metric_sample": 99,
            "log_event": 2,
            "alert_event": 2,
            "trace_span": 7,
            "document_version": 5,
        },
    ),
    "walkthrough-b": (
        "batch-358f83f69163d956b58523b0",
        "a74572d609ac103b4e65bd8daafc1141bda723ae069fcfb3d1b3a94552acde84",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 3,
            "incident_evidence_link": 105,
            "deployment": 0,
            "metric_sample": 81,
            "log_event": 1,
            "alert_event": 1,
            "trace_span": 4,
            "document_version": 5,
        },
    ),
    "walkthrough-c": (
        "batch-1337fddd81c65839141dd685",
        "c211197addf51bb95144940e0a5fd85068ed1a9b794c6d5d14cd709e82702e5c",
        {
            "service": 6,
            "service_dependency": 4,
            "incident": 1,
            "incident_event": 4,
            "incident_evidence_link": 121,
            "deployment": 1,
            "metric_sample": 90,
            "log_event": 2,
            "alert_event": 2,
            "trace_span": 7,
            "document_version": 5,
        },
    ),
}


def _source_rows(
    dataset: SyntheticDataset,
    records: tuple[SourceRecord, ...] | None = None,
) -> tuple[BronzeSourceRow, ...]:
    chosen = dataset.records if records is None else records
    counts = Counter(record.source_name for record in chosen)
    return tuple(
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
        for record in chosen
    )


def _rewrite_row(
    row: BronzeSourceRow,
    changes: Mapping[str, object],
    *,
    source_version: int | None = None,
) -> BronzeSourceRow:
    payload = json.loads(row.payload_json)
    payload.update(changes)
    payload_json = canonical_json(payload)
    return replace(
        row,
        source_version=row.source_version if source_version is None else source_version,
        payload_json=payload_json,
        payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
    )


def _rows_for(plan: SilverPlan, table_name: str) -> list[dict[str, object]]:
    return [
        dict(row.values) for row in plan.normalized_rows if row.table_name == table_name
    ]


def _replace_metric(
    rows: list[BronzeSourceRow], changes: Mapping[str, object]
) -> BronzeSourceRow:
    index = next(i for i, row in enumerate(rows) if row.source_name == "metric_sample")
    rewritten = _rewrite_row(rows[index], changes)
    rows[index] = rewritten
    return rewritten


def test_seconds_metric_converts_to_milliseconds_with_exact_precision() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    rows = list(_source_rows(dataset))
    rewritten = _replace_metric(
        rows, {"measurement_unit": "s", "measurement_value": 0.123456789}
    )

    plan = build_silver_plan(dataset.batch_id, rows)
    converted = [
        row
        for row in _rows_for(plan, "metric_sample")
        if row["source_record_id"] == rewritten.source_record_id
    ]

    assert len(converted) == 1
    assert converted[0]["measurement_unit"] == "ms"
    assert converted[0]["measurement_value"] == Decimal("123.456789")
    # Bronze lineage still points at the raw seconds payload.
    assert converted[0]["payload_sha256"] == rewritten.payload_sha256
    assert plan.quarantine_rows == ()
    assert plan.status == "SILVER_COMPLETE"


@pytest.mark.parametrize(
    "seconds_value",
    [
        0.1234567891,  # 123.4567891 ms needs 7 decimal places: no rounding allowed.
        100000000000.0,  # 1e14 ms is outside DECIMAL(20,6).
        -0.5,  # Negative latency is outside the ms range.
    ],
)
def test_seconds_metric_outside_precision_or_range_is_quarantined(
    seconds_value: float,
) -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    rows = list(_source_rows(dataset))
    rewritten = _replace_metric(
        rows, {"measurement_unit": "s", "measurement_value": seconds_value}
    )

    plan = build_silver_plan(dataset.batch_id, rows)

    assert not any(
        row["source_record_id"] == rewritten.source_record_id
        for row in _rows_for(plan, "metric_sample")
    )
    quarantines = [
        row
        for row in plan.quarantine_rows
        if row.source_record_id == rewritten.source_record_id
    ]
    assert [row.rule_code for row in quarantines] == ["INVALID_VALUE"]
    assert plan.status == "PARTIAL"


def test_count_per_second_metric_is_quarantined_as_invalid_unit() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    rows = list(_source_rows(dataset))
    rewritten = _replace_metric(rows, {"measurement_unit": "count/s"})

    plan = build_silver_plan(dataset.batch_id, rows)

    assert not any(
        row["source_record_id"] == rewritten.source_record_id
        for row in _rows_for(plan, "metric_sample")
    )
    quarantines = [
        row
        for row in plan.quarantine_rows
        if row.source_record_id == rewritten.source_record_id
    ]
    assert [row.rule_code for row in quarantines] == ["INVALID_UNIT"]
    assert plan.status == "PARTIAL"


@pytest.mark.parametrize(
    "scenario", ["walkthrough-a", "walkthrough-b", "walkthrough-c"]
)
def test_v1_fixture_identity_and_silver_read_are_unchanged(scenario: str) -> None:
    batch_id, logical_sha256, expected_counts = V1_PINNED[scenario]
    dataset = generate_dataset(GeneratorConfig(scenario=scenario, seed=42))  # type: ignore[arg-type]

    assert dataset.batch_id == batch_id
    assert dataset.logical_sha256 == logical_sha256
    assert len(dataset.records) == sum(expected_counts.values())

    plan = build_silver_plan(dataset.batch_id, _source_rows(dataset))
    assert plan.status == "SILVER_COMPLETE"
    assert plan.quarantine_rows == ()
    silver_counts = Counter(row.values["source_name"] for row in plan.normalized_rows)
    assert dict(silver_counts) == {k: v for k, v in expected_counts.items() if v > 0}

    # Canonical v1 payloads pass through untouched: every Silver metric row
    # carries the Bronze value and unit exactly, with Bronze payload lineage.
    payload_by_id = {
        record.source_record_id: record.payload
        for record in dataset.records
        if record.source_name == "metric_sample"
    }
    for row in _rows_for(plan, "metric_sample"):
        payload = payload_by_id[str(row["source_record_id"])]
        assert row["measurement_unit"] == payload["measurement_unit"]
        assert row["measurement_value"] == Decimal(str(payload["measurement_value"]))


def test_alias_reuse_resolves_by_interval_across_time() -> None:
    validate_service_alias_intervals(SERVICE_ALIAS_INTERVALS)

    def resolve(alias: str, effective_at: datetime, cutoff: datetime) -> str:
        return resolve_service_alias(
            SERVICE_ALIAS_INTERVALS,
            environment_id=ENVIRONMENT_ID,
            alias=alias,
            effective_at_utc=effective_at,
            cutoff_utc=cutoff,
        )

    # edge is reused at +6h; the boundary itself belongs to the new interval.
    assert (
        resolve(
            "edge", BATCH_START + timedelta(hours=1), BATCH_START + timedelta(hours=7)
        )
        == "edge-gateway"
    )
    assert (
        resolve(
            "edge", BATCH_START + timedelta(hours=6), BATCH_START + timedelta(hours=6)
        )
        == "search-api"
    )
    assert (
        resolve(
            "edge",
            BATCH_START + timedelta(hours=6) - timedelta(seconds=1),
            BATCH_START + timedelta(hours=7),
        )
        == "edge-gateway"
    )
    # pay is reused at +3h.
    assert (
        resolve(
            "pay", BATCH_START + timedelta(hours=2), BATCH_START + timedelta(hours=4)
        )
        == "payments-adapter"
    )
    assert (
        resolve(
            "pay", BATCH_START + timedelta(hours=3), BATCH_START + timedelta(hours=3)
        )
        == "payment-provider-sim"
    )
    assert (
        resolve(
            "checkout",
            BATCH_START + timedelta(days=100),
            BATCH_START + timedelta(days=100),
        )
        == "checkout-api"
    )


def test_alias_resolution_distinguishes_environment_effective_and_available() -> None:
    def resolve_reason(
        environment_id: str, alias: str, effective_at: datetime, cutoff: datetime
    ) -> str:
        with pytest.raises(ServiceAliasResolutionError) as raised:
            resolve_service_alias(
                SERVICE_ALIAS_INTERVALS,
                environment_id=environment_id,
                alias=alias,
                effective_at_utc=effective_at,
                cutoff_utc=cutoff,
            )
        return raised.value.reason_code

    assert (
        resolve_reason("other-environment", "edge", BATCH_START, BATCH_START)
        == ALIAS_NOT_FOUND
    )
    assert (
        resolve_reason(
            ENVIRONMENT_ID, "edge", BATCH_START - timedelta(days=366), BATCH_START
        )
        == ALIAS_NOT_EFFECTIVE
    )
    # Effective after +6h but the reuse interval is not available until +6h.
    assert (
        resolve_reason(
            ENVIRONMENT_ID,
            "edge",
            BATCH_START + timedelta(hours=7),
            BATCH_START + timedelta(hours=5),
        )
        == ALIAS_NOT_AVAILABLE
    )


def test_alias_interval_overlap_is_rejected_but_touching_intervals_are_valid() -> None:
    overlapping = (
        ServiceAliasInterval(
            ENVIRONMENT_ID,
            "edge",
            "edge-gateway",
            BATCH_START,
            BATCH_START + timedelta(hours=2),
            BATCH_START,
        ),
        ServiceAliasInterval(
            ENVIRONMENT_ID,
            "edge",
            "search-api",
            BATCH_START + timedelta(hours=1),
            None,
            BATCH_START + timedelta(hours=1),
        ),
    )
    with pytest.raises(ValueError, match="overlap"):
        validate_service_alias_intervals(overlapping)

    # The frozen vocabulary only touches at endpoints, which is valid.
    validate_service_alias_intervals(SERVICE_ALIAS_INTERVALS)


def test_alias_interval_can_be_built_from_a_service_read_row() -> None:
    row: dict[str, object] = {
        "environment_id": ENVIRONMENT_ID,
        "service_id": "search-api",
        "service_name": "Search API",
        "valid_from_utc": BATCH_START + timedelta(hours=6),
        "valid_to_utc": None,
        "source_available_at_utc": BATCH_START + timedelta(hours=6),
    }
    interval = ServiceAliasInterval.from_service_read_row(row, "edge")

    resolved = resolve_service_alias(
        (interval,),
        environment_id=ENVIRONMENT_ID,
        alias="edge",
        effective_at_utc=BATCH_START + timedelta(hours=8),
        cutoff_utc=BATCH_START + timedelta(hours=8),
    )
    assert resolved == "search-api"


def _span(
    trace_id: str, span_id: str, parent_span_id: str | None, available_at: datetime
) -> dict[str, object]:
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent_span_id,
        "source_available_at_utc": available_at,
    }


def test_partial_span_parent_exists_in_silver_but_is_not_visible_at_cutoff() -> None:
    cutoff = BATCH_START + timedelta(hours=7)
    # Ledger chain S1 -> S2 -> S4 -> S3: span S3 hangs on parent S4, which
    # only becomes available 20 minutes after the primary cutoff.
    spans = [
        _span("trace-partial", "S1", None, BATCH_START),
        _span("trace-partial", "S2", "S1", BATCH_START),
        _span("trace-partial", "S4", "S2", cutoff + timedelta(minutes=20)),
        _span("trace-partial", "S3", "S4", BATCH_START),
        _span("trace-complete", "A1", None, BATCH_START),
        _span("trace-complete", "A2", "A1", BATCH_START),
    ]

    at_cutoff = {
        span.span_id: span.state
        for span in derive_span_coverage(spans, cutoff_utc=cutoff)
    }
    assert at_cutoff["S3"] == "PARTIAL"
    assert at_cutoff["S4"] == "NOT_VISIBLE"
    assert at_cutoff["S1"] == "COMPLETE"
    assert at_cutoff["S2"] == "COMPLETE"
    assert at_cutoff["A2"] == "COMPLETE"
    trace_states = {
        trace.trace_id: trace.state
        for trace in derive_trace_coverage(spans, cutoff_utc=cutoff)
    }
    assert trace_states == {"trace-complete": "COMPLETE", "trace-partial": "PARTIAL"}
    assert {
        trace.trace_id: trace.state
        for trace in derive_trace_coverage(
            spans, cutoff_utc=cutoff + timedelta(minutes=20)
        )
    }["trace-partial"] == "COMPLETE"


def test_orphan_span_is_distinguished_from_partial_coverage() -> None:
    spans = [
        _span("trace-orphan", "root", None, BATCH_START),
        _span("trace-orphan", "lost", "missing-parent", BATCH_START),
    ]

    coverage = {
        span.span_id: span.state
        for span in derive_span_coverage(spans, cutoff_utc=BATCH_START)
    }
    assert coverage == {"lost": "ORPHAN", "root": "COMPLETE"}
    assert derive_trace_coverage(spans, cutoff_utc=BATCH_START) == (
        TraceCoverage("trace-orphan", "ORPHAN"),
    )


def test_partial_trace_survives_silver_and_orphan_is_quarantined() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    clock = dataset.config.scenario_clock_utc
    rows = list(_source_rows(dataset))
    spans = [row for row in rows if row.source_name == "trace_span"]
    payloads = [json.loads(row.payload_json) for row in spans]
    parent_ids = {
        payload["parent_span_id"]
        for payload in payloads
        if payload.get("parent_span_id")
    }
    parent_index = next(
        i
        for i, row in enumerate(rows)
        if row.source_name == "trace_span"
        and json.loads(row.payload_json)["span_id"] in parent_ids
        and json.loads(row.payload_json).get("parent_span_id") is not None
    )
    parent_row = rows[parent_index]
    parent_payload = json.loads(parent_row.payload_json)
    rows[parent_index] = _rewrite_row(
        parent_row,
        {
            "source_available_at_utc": (clock + timedelta(minutes=20))
            .isoformat()
            .replace("+00:00", "Z")
        },
    )

    plan = build_silver_plan(dataset.batch_id, rows)
    # The late parent exists in Silver, so its visible child is not quarantined.
    assert plan.status == "SILVER_COMPLETE"
    silver_spans = _rows_for(plan, "trace_span")
    coverage = {
        (item.trace_id, item.span_id): item
        for item in derive_span_coverage(silver_spans, cutoff_utc=clock)
    }
    child = next(
        span
        for span in silver_spans
        if span["parent_span_id"] == parent_payload["span_id"]
    )
    assert coverage[(child["trace_id"], child["span_id"])].state == "PARTIAL"

    # A span whose parent is absent from the batch stays quarantined.
    orphan_index = next(
        i
        for i, row in enumerate(rows)
        if row.source_name == "trace_span"
        and json.loads(row.payload_json).get("parent_span_id")
    )
    orphan_row = rows[orphan_index]
    rows[orphan_index] = _rewrite_row(orphan_row, {"parent_span_id": "missing-parent"})
    orphan_plan = build_silver_plan(dataset.batch_id, rows)
    assert any(
        row.source_record_id == orphan_row.source_record_id
        and row.rule_code == "MISSING_FOREIGN_REFERENCE"
        for row in orphan_plan.quarantine_rows
    )


def _with_deployment_versions(
    dataset: SyntheticDataset, extra: BronzeSourceRow
) -> tuple[BronzeSourceRow, ...]:
    rows = list(_source_rows(dataset))
    rows.append(extra)
    deployment_count = sum(1 for row in rows if row.source_name == "deployment")
    return tuple(
        replace(row, received_count=deployment_count)
        if row.source_name == "deployment"
        else row
        for row in rows
    )


def test_paired_deployment_rollback_is_a_second_version_of_the_same_id() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    source_rows = _source_rows(dataset)
    rollout = next(row for row in source_rows if row.source_name == "deployment")
    rollout_payload = json.loads(rollout.payload_json)
    rollback_started = datetime.fromisoformat(
        str(rollout_payload["completed_at_utc"])
    ) + timedelta(minutes=5)
    rollback = _rewrite_row(
        rollout,
        {
            "state": "ROLLED_BACK",
            "started_at_utc": rollback_started.isoformat().replace("+00:00", "Z"),
            "completed_at_utc": (rollback_started + timedelta(minutes=2))
            .isoformat()
            .replace("+00:00", "Z"),
            "source_available_at_utc": rollback_started.isoformat().replace(
                "+00:00", "Z"
            ),
        },
        source_version=2,
    )

    plan = build_silver_plan(
        dataset.batch_id, _with_deployment_versions(dataset, rollback)
    )
    deployments = _rows_for(plan, "deployment")
    paired = [
        row
        for row in deployments
        if row["deployment_id"] == rollout_payload["deployment_id"]
    ]

    assert plan.status == "SILVER_COMPLETE"
    assert {
        (row["source_version"], row["state"], row["release_version"]) for row in paired
    } == {
        (1, "SUCCEEDED", rollout_payload["release_version"]),
        (2, "ROLLED_BACK", rollout_payload["release_version"]),
    }


def test_conflicting_payload_for_one_deployment_version_is_quarantined() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=42))
    source_rows = _source_rows(dataset)
    rollout = next(row for row in source_rows if row.source_name == "deployment")
    first = _rewrite_row(rollout, {"state": "ROLLED_BACK"}, source_version=2)
    # A second source record carrying the same deployment_id and version
    # but a different state conflicts on the business key, not the source key.
    conflicting = replace(
        _rewrite_row(rollout, {"state": "FAILED"}, source_version=2),
        source_record_id=f"{rollout.source_record_id}-copy",
    )

    rows = _with_deployment_versions(dataset, first)
    rows = (*rows, conflicting)
    deployment_count = sum(1 for row in rows if row.source_name == "deployment")
    rows = tuple(
        replace(row, received_count=deployment_count)
        if row.source_name == "deployment"
        else row
        for row in rows
    )
    plan = build_silver_plan(dataset.batch_id, rows)

    assert not any(
        row["deployment_id"] == json.loads(rollout.payload_json)["deployment_id"]
        and row["source_version"] == 2
        for row in _rows_for(plan, "deployment")
    )
    assert any(row.rule_code == "BUSINESS_KEY_CONFLICT" for row in plan.quarantine_rows)
