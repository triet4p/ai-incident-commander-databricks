from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from hashlib import sha256
from typing import cast

import pytest

from synthetic_incidents.bronze import ColumnMetadata, TableMetadata
from synthetic_incidents.cli import _diagnostic_timestamp
from synthetic_incidents.config import CONTRACT_VERSION, GENERATOR_VERSION, GeneratorConfig
from synthetic_incidents.databricks_gold import DatabricksGoldStore
from synthetic_incidents.databricks_sql import DatabricksCliSqlExecutor
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.gold import (
    GoldDiagnosticReader,
    GoldError,
    GoldPublisher,
    build_gold_plan,
)
from synthetic_incidents.gold_contracts import (
    GOLD_TIMELINE_SPEC,
    GoldConflictError,
    GoldGuardError,
    GoldInspection,
    GoldPlan,
    ExpectedQuarantine,
    GoldTarget,
    validate_gold_inspection,
)
from synthetic_incidents.gold_sql import (
    build_create_timeline_sql,
    build_alert_dependency_context_sql,
    build_merge_timeline_sql,
    build_timeline_query_sql,
)
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.silver import build_silver_plan
from synthetic_incidents.silver_contracts import (
    SILVER_TABLES_BY_NAME,
    BronzeSourceRow,
    SilverRow,
)

INGESTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
SCENARIO_CLOCK = datetime(2030, 4, 15, 14, 20, tzinfo=UTC)


def _bronze_rows(
    dataset: SyntheticDataset,
    changes: dict[str, dict[str, object]] | None = None,
) -> tuple[BronzeSourceRow, ...]:
    edits = {} if changes is None else changes
    counts = Counter(record.source_name for record in dataset.records)
    rows: list[BronzeSourceRow] = []
    for record in dataset.records:
        payload = record.payload
        payload.update(edits.get(record.source_record_id, {}))
        payload_json = canonical_json(payload)
        rows.append(
            BronzeSourceRow(
                batch_id=dataset.batch_id,
                source_name=record.source_name,
                source_record_id=record.source_record_id,
                source_version=record.source_version,
                payload_json=payload_json,
                payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
                ingested_at_utc=INGESTED_AT,
                contract_version=CONTRACT_VERSION,
                generator_version=GENERATOR_VERSION,
                seed=dataset.config.seed,
                received_count=counts[record.source_name],
                batch_status="BRONZE_COMPLETE",
            )
        )
    return tuple(rows)


def _fixture(
    scenario: str = "walkthrough-a",
    *,
    seed: int = 707,
    changes: dict[str, dict[str, object]] | None = None,
) -> tuple[SyntheticDataset, tuple[SilverRow, ...]]:
    dataset = generate_dataset(
        GeneratorConfig(
            scenario=scenario,
            seed=seed,
            scenario_clock_utc=SCENARIO_CLOCK,
        )
    )
    silver = build_silver_plan(dataset.batch_id, _bronze_rows(dataset, changes))
    return dataset, silver.normalized_rows


class FixtureGoldQueryExecutor:
    def __init__(self, rows: tuple[SilverRow, ...]) -> None:
        self._rows = rows

    def query(self, statement: str) -> list[dict[str, object]]:
        for table_name in sorted(SILVER_TABLES_BY_NAME, key=len, reverse=True):
            table_fqn = f"ai_incident_commander.silver_layer.{table_name}"
            if table_fqn in statement:
                return [
                    dict(row.values) for row in self._rows if row.table_name == table_name
                ]
        return []


class FixtureGoldSnapshotQueryExecutor(FixtureGoldQueryExecutor):
    def __init__(
        self,
        rows: tuple[SilverRow, ...],
        existing_gold_rows: tuple[dict[str, object], ...],
    ) -> None:
        super().__init__(rows)
        self._existing_gold_rows = existing_gold_rows
        self.executed_statements: list[str] = []

    def query(self, statement: str) -> list[dict[str, object]]:
        if "FROM ai_incident_commander.bronze_layer.ingest_batch" in statement:
            statuses = {
                (
                    str(row.values["source_batch_id"]),
                    str(row.values["source_name"]),
                )
                for row in self._rows
            }
            return [
                {
                    "batch_id": batch_id,
                    "source_name": source_name,
                    "status": "SILVER_COMPLETE",
                }
                for batch_id, source_name in sorted(statuses)
            ]
        if "FROM ai_incident_commander.gold_layer.incident_timeline" in statement:
            return [dict(row) for row in self._existing_gold_rows]
        return super().query(statement)

    def execute(self, statement: str) -> None:
        self.executed_statements.append(statement)



def _incident_id(dataset: SyntheticDataset) -> str:
    return next(
        record.source_record_id
        for record in dataset.records
        if record.source_name == "incident"
    )


def _timeline_by_source(rows: tuple[GoldRow, ...]) -> dict[str, list[GoldRow]]:
    grouped: dict[str, list[GoldRow]] = {}
    for row in rows:
        grouped.setdefault(cast(str, row.values["source_name"]), []).append(row)
    return grouped


def test_gold_follows_alert_through_service_dependencies_and_excludes_distractors() -> None:
    dataset, silver_rows = _fixture()
    plan = build_gold_plan(silver_rows, _incident_id(dataset), SCENARIO_CLOCK)
    timeline = _timeline_by_source(plan.rows)

    assert set(plan.context.scope_service_ids) == {
        "checkout-api",
        "inventory-service",
        "payments-adapter",
        "payment-provider-sim",
    }
    assert ("checkout-api", "inventory-service") in plan.context.dependency_edges
    assert ("checkout-api", "payments-adapter") in plan.context.dependency_edges
    assert ("payments-adapter", "payment-provider-sim") in plan.context.dependency_edges
    assert "profile-service" not in plan.context.scope_service_ids
    assert "edge-gateway" not in plan.context.scope_service_ids

    alert_rows = timeline["alert_event"]
    assert alert_rows
    assert all(row.values["service_id"] == "checkout-api" for row in alert_rows)
    assert any(
        row.values["service_id"] == "inventory-service"
        for row in timeline["metric_sample"]
    )
    assert any(
        row.values["service_id"] == "payment-provider-sim"
        for row in timeline["metric_sample"]
    )
    assert any(
        row.values["service_id"] == "checkout-api" for row in timeline["deployment"]
    )
    assert all(
        row.values["service_id"] != "profile-service" for row in timeline["deployment"]
    )
    assert any(row.values["evidence_type"] == "INCIDENT_EVENT" for row in plan.rows)
    allowed_evidence_types = {
        "INCIDENT_EVENT",
        "DEPLOYMENT",
        "METRIC",
        "LOG",
        "TRACE_SPAN",
        "ALERT_EVENT",
    }
    assert {row.values["evidence_type"] for row in plan.rows} <= allowed_evidence_types
    assert all(
        row.values["measurement_value"] is None
        for row in plan.rows
        if row.values["evidence_type"] != "METRIC"
    )

    source_by_key = {
        (
            row.values["source_name"],
            row.values["source_record_id"],
            row.values["source_version"],
        ): row
        for row in silver_rows
    }
    expected_columns = {column.name for column in GOLD_TIMELINE_SPEC.columns}
    for timeline_row in plan.rows:
        values = timeline_row.values
        source = source_by_key[
            (values["source_name"], values["source_record_id"], values["source_version"])
        ]
        assert set(values) == expected_columns
        assert values["source_batch_id"] == source.values["source_batch_id"]
        assert values["payload_sha256"] == source.values["payload_sha256"]
        assert (
            values["source_available_at_utc"] == source.values["source_available_at_utc"]
        )
        assert values["business_sha256"] == source.values["business_sha256"]


def test_gold_uses_half_open_event_windows_and_inclusive_availability_cutoff() -> None:
    dataset = generate_dataset(GeneratorConfig(seed=708, scenario_clock_utc=SCENARIO_CLOCK))
    metric_records = [
        record
        for record in dataset.records
        if record.source_name == "metric_sample"
        and record.payload["service_id"] == "checkout-api"
    ]
    window_start = SCENARIO_CLOCK - timedelta(minutes=35)
    window_end = SCENARIO_CLOCK + timedelta(minutes=10)
    before = SCENARIO_CLOCK - timedelta(minutes=1)
    after = SCENARIO_CLOCK + timedelta(seconds=1)
    changes = {
        metric_records[0].source_record_id: {
            "event_time_utc": window_start.isoformat().replace("+00:00", "Z"),
            "source_available_at_utc": SCENARIO_CLOCK.isoformat().replace("+00:00", "Z"),
        },
        metric_records[1].source_record_id: {
            "event_time_utc": window_end.isoformat().replace("+00:00", "Z"),
            "source_available_at_utc": SCENARIO_CLOCK.isoformat().replace("+00:00", "Z"),
        },
        metric_records[2].source_record_id: {
            "event_time_utc": before.isoformat().replace("+00:00", "Z"),
            "source_available_at_utc": after.isoformat().replace("+00:00", "Z"),
        },
    }
    dataset, silver_rows = _fixture(seed=708, changes=changes)
    plan = build_gold_plan(silver_rows, _incident_id(dataset), SCENARIO_CLOCK)
    selected_ids = {
        row.values["source_record_id"]
        for row in plan.rows
        if row.values["evidence_type"] == "METRIC"
    }

    assert metric_records[0].source_record_id in selected_ids
    assert metric_records[1].source_record_id not in selected_ids
    assert metric_records[2].source_record_id not in selected_ids


def test_gold_selects_latest_version_visible_at_cutoff_before_window_filtering() -> None:
    dataset, silver_rows = _fixture(seed=709)
    source = next(
        row
        for row in silver_rows
        if row.table_name == "metric_sample" and row.values["service_id"] == "checkout-api"
    )
    newer_values = dict(source.values)
    newer_values["source_version"] = 2
    newer_values["event_time_utc"] = SCENARIO_CLOCK + timedelta(minutes=10)
    newer_values["source_available_at_utc"] = SCENARIO_CLOCK
    newer_values["business_sha256"] = "f" * 64
    newer = replace(source, values=newer_values)
    plan = build_gold_plan((*silver_rows, newer), _incident_id(dataset), SCENARIO_CLOCK)

    assert all(row.values["source_record_id"] != source.values["source_record_id"] for row in plan.rows)


def test_gold_does_not_follow_dependency_at_its_exclusive_valid_to_time() -> None:
    dataset, silver_rows = _fixture(seed=715)
    metric = next(
        row
        for row in silver_rows
        if row.table_name == "metric_sample"
        and row.values["service_id"] == "inventory-service"
        and row.values["event_time_utc"] == SCENARIO_CLOCK - timedelta(minutes=12)
    )
    dependency = next(
        row
        for row in silver_rows
        if row.table_name == "service_dependency"
        and row.values["caller_service_id"] == "checkout-api"
        and row.values["dependency_service_id"] == "inventory-service"
    )
    dependency_values = dict(dependency.values)
    dependency_values["valid_to_utc"] = metric.values["event_time_utc"]
    adjusted_rows = tuple(
        replace(row, values=dependency_values) if row is dependency else row
        for row in silver_rows
    )

    plan = build_gold_plan(adjusted_rows, _incident_id(dataset), SCENARIO_CLOCK)

    assert "inventory-service" in plan.context.scope_service_ids
    assert all(
        row.values["source_record_id"] != metric.values["source_record_id"]
        for row in plan.rows
    )


def test_gold_excludes_late_trace_until_its_availability_time_and_reports_gaps() -> None:
    dataset, silver_rows = _fixture("walkthrough-b", seed=710)
    incident_id = _incident_id(dataset)
    at_original_cutoff = build_gold_plan(silver_rows, incident_id, SCENARIO_CLOCK)
    late_cutoff = SCENARIO_CLOCK + timedelta(minutes=12)
    after_late_arrival = build_gold_plan(silver_rows, incident_id, late_cutoff)

    assert not any(
        row.values["evidence_type"] == "TRACE_SPAN" for row in at_original_cutoff.rows
    )
    assert not any(
        row.values["evidence_type"] == "TRACE_SPAN"
        and row.values["service_id"] == "inventory-service"
        for row in at_original_cutoff.rows
    )
    assert any(
        row.values["evidence_type"] == "TRACE_SPAN" for row in after_late_arrival.rows
    )
    assert any(
        gap.service_id == "inventory-service" and gap.evidence_type == "TRACE_SPAN"
        for gap in at_original_cutoff.context.missing_telemetry
    )
    assert any(
        gap.service_id == "inventory-service" and gap.evidence_type == "TRACE_SPAN"
        for gap in after_late_arrival.context.missing_telemetry
    )



def test_gold_scopes_same_window_evidence_by_incident_links() -> None:
    incident_dataset, incident_rows = _fixture("walkthrough-b", seed=720709)
    _, other_rows = _fixture("walkthrough-a", seed=720707)
    incident = next(row for row in incident_rows if row.table_name == "incident")
    window_start = incident.values["window_start_utc"]
    window_end = incident.values["window_end_utc"]
    foreign_metric = next(
        row
        for row in other_rows
        if row.table_name == "metric_sample"
        and row.values["service_id"] == "checkout-api"
        and window_start <= row.values["event_time_utc"] < window_end
        and row.values["source_available_at_utc"] <= SCENARIO_CLOCK
    )
    foreign_ref = (
        foreign_metric.values["source_name"],
        foreign_metric.values["source_record_id"],
        foreign_metric.values["source_version"],
    )
    incident_links = [
        row for row in incident_rows if row.table_name == "incident_evidence_link"
    ]
    assert not any(
        (
            row.values["evidence_source_name"],
            row.values["evidence_source_record_id"],
            row.values["evidence_source_version"],
        )
        == foreign_ref
        for row in incident_links
    )

    plan = build_gold_plan(
        (*incident_rows, foreign_metric),
        _incident_id(incident_dataset),
        SCENARIO_CLOCK,
    )

    planned_refs = {
        (
            row.values["source_name"],
            row.values["source_record_id"],
            row.values["source_version"],
        )
        for row in plan.rows
    }
    assert foreign_ref not in planned_refs
    service_window_link = next(
        row for row in incident_links if row.values["link_basis"] == "SERVICE_WINDOW"
    )
    linked_values = dict(service_window_link.values)
    linked_values.update(
        {
            "source_record_id": "cross-batch-evidence-link",
            "evidence_source_name": foreign_ref[0],
            "evidence_source_record_id": foreign_ref[1],
            "evidence_source_version": foreign_ref[2],
            "source_available_at_utc": foreign_metric.values["source_available_at_utc"],
        }
    )
    linked_incident_link = replace(service_window_link, values=linked_values)
    linked_plan = build_gold_plan(
        (*incident_rows, foreign_metric, linked_incident_link),
        _incident_id(incident_dataset),
        SCENARIO_CLOCK,
    )
    linked_refs = {
        (
            row.values["source_name"],
            row.values["source_record_id"],
            row.values["source_version"],
        )
        for row in linked_plan.rows
    }
    assert foreign_ref in linked_refs
    assert any(
        row.values["source_name"] == "metric_sample"
        and row.values["source_batch_id"] == incident_dataset.batch_id
        for row in plan.rows
    )


def test_gold_rejects_ambiguous_incidents_and_conflicting_links() -> None:
    dataset, silver_rows = _fixture(seed=711)
    incident_id = _incident_id(dataset)
    incident = next(row for row in silver_rows if row.table_name == "incident")
    duplicate_incident_values = dict(incident.values)
    duplicate_incident_values["source_record_id"] = "ambiguous-incident-source"
    ambiguous_incident = replace(incident, values=duplicate_incident_values)

    with pytest.raises(GoldError, match="not uniquely available"):
        build_gold_plan((*silver_rows, ambiguous_incident), incident_id, SCENARIO_CLOCK)

    link = next(row for row in silver_rows if row.table_name == "incident_evidence_link")
    conflicting_link_values = dict(link.values)
    conflicting_link_values.update(
        {
            "source_record_id": "conflicting-link-source",
            "source_version": 2,
            "link_basis": "SOURCE_REFERENCE",
            "payload_sha256": "e" * 64,
            "business_sha256": "f" * 64,
        }
    )
    conflicting_link = replace(link, values=conflicting_link_values)

    with pytest.raises(GoldConflictError, match="conflicting incident link bases"):
        build_gold_plan((*silver_rows, conflicting_link), incident_id, SCENARIO_CLOCK)


def test_gold_published_rows_exclude_evaluator_labels() -> None:
    dataset, silver_rows = _fixture(seed=712)
    plan = build_gold_plan(silver_rows, _incident_id(dataset), SCENARIO_CLOCK)
    contract_columns = {column.name for column in GOLD_TIMELINE_SPEC.columns}
    forbidden_columns = {
        "ground_truth",
        "label",
        "rubric",
        "score",
        "expected_answer",
        "root_cause",
    }

    assert contract_columns.isdisjoint(forbidden_columns)
    assert all(set(row.values).issubset(contract_columns) for row in plan.rows)


def test_gold_rejects_naive_cutoffs_and_windows_outside_the_incident() -> None:
    dataset, silver_rows = _fixture(seed=711)
    incident_id = _incident_id(dataset)
    with pytest.raises(ValueError, match="offset"):
        build_gold_plan(silver_rows, incident_id, datetime(2030, 4, 15, 14, 20))
    with pytest.raises(ValueError, match="inside the incident window"):
        build_gold_plan(
            silver_rows,
            incident_id,
            SCENARIO_CLOCK,
            window_start_utc=SCENARIO_CLOCK - timedelta(minutes=36),
            window_end_utc=SCENARIO_CLOCK,
        )
    with pytest.raises(argparse.ArgumentTypeError, match="explicit offset"):
        _diagnostic_timestamp("2030-04-15T14:20:00")
    offset_cutoff = SCENARIO_CLOCK.astimezone(timezone(timedelta(hours=2)))
    assert offset_cutoff == SCENARIO_CLOCK
    assert _diagnostic_timestamp("2030-04-15T16:20:00+02:00") == SCENARIO_CLOCK


def test_gold_replay_is_idempotent_and_same_cutoff_cannot_gain_new_evidence() -> None:
    dataset, silver_rows = _fixture(seed=712)
    store = MemoryGoldStore(silver_rows)
    publisher = GoldPublisher(store)
    incident_id = _incident_id(dataset)
    first = publisher.publish(incident_id, SCENARIO_CLOCK)
    first_rows = tuple(store.rows)
    replay = publisher.publish(incident_id, SCENARIO_CLOCK)

    assert replay == first
    assert tuple(store.rows) == first_rows
    assert len(store.rows) == first.timeline_count

    metric = next(row for row in silver_rows if row.table_name == "metric_sample")
    delayed_values = dict(metric.values)
    delayed_values["source_available_at_utc"] = SCENARIO_CLOCK
    delayed_values["metric_sample_id"] = "late-visible-sample"
    delayed_values["source_record_id"] = "late-visible-source"
    delayed_values["source_batch_id"] = "batch-late-visible"
    delayed_values["payload_sha256"] = "a" * 64
    delayed_values["business_sha256"] = "b" * 64
    delayed = replace(metric, values=delayed_values)
    incident_link = next(
        row
        for row in silver_rows
        if row.table_name == "incident_evidence_link"
        and row.values["evidence_source_name"] == "metric_sample"
    )
    incident_link_values = dict(incident_link.values)
    incident_link_values.update(
        {
            "source_record_id": "late-visible-link",
            "source_batch_id": "batch-late-visible",
            "evidence_source_record_id": "late-visible-source",
            "evidence_source_version": delayed.values["source_version"],
            "source_available_at_utc": SCENARIO_CLOCK,
            "payload_sha256": "c" * 64,
            "business_sha256": "d" * 64,
        }
    )
    delayed_link = replace(incident_link, values=incident_link_values)
    store.source_rows = (*silver_rows, delayed, delayed_link)
    with pytest.raises(GoldConflictError, match="immutable"):
        publisher.publish(incident_id, SCENARIO_CLOCK)
    assert tuple(store.rows) == first_rows
    with pytest.raises(GoldConflictError, match="immutable"):
        GoldDiagnosticReader(store).query(incident_id, SCENARIO_CLOCK)


def test_gold_reader_returns_matching_bounded_snapshot_and_telemetry_gaps() -> None:
    dataset, silver_rows = _fixture("walkthrough-b", seed=714)
    store = MemoryGoldStore(silver_rows)
    incident_id = _incident_id(dataset)
    GoldPublisher(store).publish(incident_id, SCENARIO_CLOCK)
    result = GoldDiagnosticReader(store).query(
        incident_id,
        SCENARIO_CLOCK,
        max_rows=500,
    )

    assert result.timeline_rows == tuple(store.rows)
    assert result.context.scope_service_ids
    assert any(
        gap.service_id == "inventory-service" and gap.evidence_type == "TRACE_SPAN"
        for gap in result.context.missing_telemetry
    )
    with pytest.raises(ValueError, match="max_rows"):
        GoldDiagnosticReader(store).query(
            incident_id,
            SCENARIO_CLOCK,
            max_rows=10_001,
        )


def test_gold_reader_threads_declared_quarantine_expectation() -> None:
    dataset, silver_rows = _fixture("walkthrough-b", seed=714)
    store = MemoryGoldStore(silver_rows)
    incident_id = _incident_id(dataset)
    GoldPublisher(store).publish(incident_id, SCENARIO_CLOCK)
    declared = (
        ExpectedQuarantine(
            batch_id=dataset.batch_id,
            source_name="trace_span",
            rule_code="MISSING_FOREIGN_REFERENCE",
            count=24,
        ),
    )

    GoldDiagnosticReader(store, expected_quarantines=declared).query(
        incident_id, SCENARIO_CLOCK
    )
    assert store.preflight_plans[-1].expected_quarantines == declared

    GoldDiagnosticReader(store).query(incident_id, SCENARIO_CLOCK)
    assert store.preflight_plans[-1].expected_quarantines == ()


def test_gold_sql_reads_are_bounded_and_merge_never_updates_published_rows() -> None:

    start = SCENARIO_CLOCK - timedelta(minutes=5)
    end = SCENARIO_CLOCK
    bounded = build_timeline_query_sql("incident-1", SCENARIO_CLOCK, start, end)
    assert "incident_id =" in bounded
    assert "diagnostic_cutoff_utc =" in bounded
    assert "source_available_at_utc <=" in bounded
    assert "event_time_utc >=" in bounded
    assert "event_time_utc <" in bounded
    assert "LIMIT 10001" in bounded

    context = build_alert_dependency_context_sql(
        "incident-1",
        SCENARIO_CLOCK,
        start,
        end,
        alert_event_id="alert-1",
        max_rows=25,
    )
    assert "a.evidence_id = decode(unbase64(" in context
    assert "a.source_available_at_utc <=" in context
    assert "LIMIT 26" in context
    assert "ai_incident_commander.gold_layer.incident_timeline" in context
    assert "ai_incident_commander.silver_layer.service_dependency" in context
    assert "LEFT JOIN visible_dependency" in context
    assert "LEFT JOIN visible_metric" in context
    assert "valid_to_utc IS NULL OR" in context

    dataset, silver_rows = _fixture(seed=713)
    plan = build_gold_plan(silver_rows, _incident_id(dataset), SCENARIO_CLOCK)
    merge = build_merge_timeline_sql(plan)
    assert "WHEN NOT MATCHED THEN INSERT" in merge
    assert "WHEN MATCHED THEN UPDATE" not in merge

def test_gold_adapter_loads_incident_lineage_fields_for_context() -> None:
    dataset, silver_rows = _fixture()
    incident_id = _incident_id(dataset)
    store = DatabricksGoldStore(
        cast(DatabricksCliSqlExecutor, FixtureGoldQueryExecutor(silver_rows))
    )

    context_rows = store.load_context_rows(incident_id, SCENARIO_CLOCK, None, None)
    plan = build_gold_plan(context_rows, incident_id, SCENARIO_CLOCK)

    assert plan.rows
    assert plan.context.scope_service_ids



def test_gold_adapter_publishes_new_incident_and_rejects_changed_snapshot() -> None:
    dataset, silver_rows = _fixture("walkthrough-b", seed=720709)
    plan = build_gold_plan(silver_rows, _incident_id(dataset), SCENARIO_CLOCK)
    assert plan.rows

    existing_table = MemoryGoldStore(())
    existing_table.created = True
    inspection = existing_table.inspect(GoldTarget())

    new_snapshot_executor = FixtureGoldSnapshotQueryExecutor(silver_rows, ())
    new_snapshot_store = DatabricksGoldStore(
        cast(DatabricksCliSqlExecutor, new_snapshot_executor)
    )
    new_snapshot_store.preflight(plan, inspection)
    new_snapshot_store.merge_timeline(plan)

    assert len(new_snapshot_executor.executed_statements) == 1
    assert "WHEN NOT MATCHED THEN INSERT" in new_snapshot_executor.executed_statements[0]
    assert "WHEN MATCHED THEN UPDATE" not in new_snapshot_executor.executed_statements[0]

    changed_rows = [dict(row.values) for row in plan.rows]
    changed_rows[0]["observation_summary"] = "different existing snapshot"
    conflicting_executor = FixtureGoldSnapshotQueryExecutor(
        silver_rows, tuple(changed_rows)
    )
    conflicting_store = DatabricksGoldStore(
        cast(DatabricksCliSqlExecutor, conflicting_executor)
    )
    with pytest.raises(GoldConflictError, match="immutable"):
        conflicting_store.preflight(plan, inspection)
    assert not conflicting_executor.executed_statements


def test_gold_create_table_sql_omits_unsupported_explicit_nullability() -> None:
    sql = build_create_timeline_sql()

    assert "incident_id STRING NOT NULL" in sql
    assert "service_id STRING," in sql
    assert "measurement_value DECIMAL(20,6)," in sql
    assert " STRING NULL" not in sql
    assert " DECIMAL(20,6) NULL" not in sql


def test_gold_inspection_rejects_non_owned_or_wrong_schema_objects() -> None:
    target = GoldTarget()
    valid_columns = tuple(
        ColumnMetadata(column.name, column.data_type, column.nullable)
        for column in GOLD_TIMELINE_SPEC.columns
    )
    table = TableMetadata(
        GOLD_TIMELINE_SPEC.name,
        "MANAGED",
        "DELTA",
        "other-user",
        GOLD_TIMELINE_SPEC.owner_comment,
        valid_columns,
    )
    with pytest.raises(GoldGuardError, match="not owned"):
        validate_gold_inspection(target, GoldInspection("current-user", True, (table,)))


class MemoryGoldStore:
    def __init__(self, source_rows: tuple[SilverRow, ...]) -> None:
        self.source_rows = source_rows
        self.rows: list[GoldRow] = []
        self.created = False
        self.preflight_plans: list[GoldPlan] = []

    def inspect(self, target: GoldTarget) -> GoldInspection:
        tables = ()
        if self.created:
            tables = (
                TableMetadata(
                    GOLD_TIMELINE_SPEC.name,
                    "MANAGED",
                    "DELTA",
                    "current-user",
                    GOLD_TIMELINE_SPEC.owner_comment,
                    tuple(
                        ColumnMetadata(column.name, column.data_type, column.nullable)
                        for column in GOLD_TIMELINE_SPEC.columns
                    ),
                ),
            )
        return GoldInspection("current-user", True, tables)

    def load_context_rows(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime | None,
        window_end_utc: datetime | None,
    ) -> tuple[SilverRow, ...]:
        return self.source_rows

    def query_timeline(
        self,
        incident_id: str,
        diagnostic_cutoff_utc: datetime,
        window_start_utc: datetime,
        window_end_utc: datetime,
        *,
        max_rows: int = 10_000,
        target: GoldTarget = GoldTarget(),
    ) -> tuple[GoldRow, ...]:
        selected = tuple(
            row
            for row in self.rows
            if row.values["incident_id"] == incident_id
            and row.values["diagnostic_cutoff_utc"] == diagnostic_cutoff_utc
            and row.values["source_available_at_utc"] <= diagnostic_cutoff_utc
            and window_start_utc <= row.values["event_time_utc"] < window_end_utc
        )
        return selected[:max_rows]

    def preflight(self, plan: GoldPlan, inspection: GoldInspection) -> None:
        self.preflight_plans.append(plan)
        existing = tuple(
            row
            for row in self.rows
            if row.values["incident_id"] == plan.context.incident_id
            and row.values["diagnostic_cutoff_utc"] == plan.context.diagnostic_cutoff_utc
        )
        if existing and _signature(existing) != _signature(plan.rows):
            raise GoldConflictError("snapshot is immutable")

    def create_missing(self, inspection: GoldInspection) -> None:
        self.created = True

    def merge_timeline(self, plan: GoldPlan) -> None:
        keys = {row.key for row in self.rows}
        self.rows.extend(row for row in plan.rows if row.key not in keys)

    def verify(self, plan: GoldPlan) -> None:
        matching = tuple(
            row
            for row in self.rows
            if row.values["incident_id"] == plan.context.incident_id
            and row.values["diagnostic_cutoff_utc"] == plan.context.diagnostic_cutoff_utc
        )
        assert _signature(matching) == _signature(plan.rows)


def _signature(rows: tuple[GoldRow, ...]) -> tuple[tuple[object, ...], ...]:
    names = tuple(column.name for column in GOLD_TIMELINE_SPEC.columns)
    return tuple(
        sorted(
            (tuple(row.values[name] for name in names) for row in rows),
            key=repr,
        )
    )
