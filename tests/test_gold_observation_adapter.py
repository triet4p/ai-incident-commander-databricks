"""Behavior checks for the read-only Gold observation adapter.

All inputs are synthetic inline fixtures.  The first checks replay published
contract examples so key and envelope hashes are not merely self-consistent;
the rest exercise cutoff, window, scope, telemetry gaps, faults and pagination.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from typing import cast

import pytest

from incident_investigation.envelope import ReasonCode, TimelineEnvelope, ToolStatus
from incident_investigation.evidence import (
    EvidenceType,
    SnapshotMetadata,
    SnapshotState,
)
from incident_investigation.gold_query import (
    TIMELINE_COLUMNS,
    TimelineFetch,
    decode_cursor,
    encode_cursor,
    key_from_row,
    render_snapshot_identity_sql,
    render_timeline_sql,
)
from incident_investigation.gold_source import (
    FixtureTimelineSource,
    SnapshotDrift,
    SourcePermissionDenied,
    SourceTimedOut,
    TimelineSource,
)
from incident_investigation.scope import InvestigationScope
from incident_investigation.timeline_tool import (
    TimelineObservationAdapter,
    TimelineQueryArgs,
    TimelineReadConfig,
)
from incident_investigation.tool_registry import TIMELINE_PAGE_SIZE_CAP

CUTOFF = "2030-04-15T14:20:00Z"
LATER_CUTOFF = "2030-04-15T14:32:00Z"
CREATED = "2030-04-15T14:45:00Z"


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def scope_mapping(cutoff: str = CUTOFF) -> dict[str, object]:
    return {
        "affected_service_id": "checkout-api",
        "batch_id": "batch-demo-01",
        "diagnostic_cutoff_utc": cutoff,
        "environment_id": "prod-eu1",
        "incident_id": "inc-demo-01",
        "investigation_id": "inv-01" if cutoff == CUTOFF else "inv-02",
        "manifest_version": "retrieval-v1",
        "native_retrieval": False,
        "ranking_config_sha256": "25125830e3fda892dab06af4f00611f608d03ba75819fd4927872ca7770a34d9",
        "retrieval_engine": {
            "config_sha256": "d2b315305842c4242e7e4aabb5bd0c5230ac8c35e25ee4b152fc29b0d03004c6",
            "id": "local-chunk-v1",
            "kind": "LOCAL_CHUNK",
            "schema": "retrieval-engine-v1",
        },
        "retrieval_snapshot_sha256": "38cc50c405d8b01bc2df09fe0389e870f9dfedf43cc327ecd8765115f3d69da6",
        "scope_policy_version": "investigation-scope-v1",
        "service_scope": ["checkout-api", "payments-db"],
        "unit_config_sha256": "a0f86546c29217a0b07321509188beb498f6869cbeb89e2cf6e014a971c6159d",
        "validity_policy": "CURRENT_AT_AS_OF",
        "window_end_utc": "2030-04-15T14:30:00Z",
        "window_start_utc": "2030-04-15T14:00:00Z",
    }


def scope_at(cutoff: str = CUTOFF) -> InvestigationScope:
    return InvestigationScope.from_mapping(scope_mapping(cutoff))


def row(**overrides: object) -> dict[str, object]:
    """One Gold observation row with the S02 lineage columns."""
    values: dict[str, object] = {
        "incident_id": "inc-demo-01",
        "diagnostic_cutoff_utc": ts(CUTOFF),
        "evidence_type": "ALERT_EVENT",
        "evidence_id": "alert-01",
        "source_version": 1,
        "environment_id": "prod-eu1",
        "service_id": "checkout-api",
        "event_time_utc": ts("2030-04-15T14:05:00Z"),
        "source_available_at_utc": ts("2030-04-15T14:05:30Z"),
        "observation_summary": "state = FIRING",
        "metric_name": None,
        "measurement_value": None,
        "measurement_unit": None,
        "source_name": "alert_event",
        "source_record_id": "alert-01",
        "source_batch_id": "batch-demo-01",
        "payload_sha256": "a" * 64,
        "business_sha256": "b" * 64,
        "contract_version": "synthetic-incident-v1",
        "generator_version": "generator-v1",
        "seed": 42,
        "ingested_at_utc": ts(CREATED),
    }
    values.update(overrides)
    return values


def contract_rows() -> list[dict[str, object]]:
    """The three observations in the published worked investigation."""
    return [
        row(),
        row(
            evidence_type="METRIC",
            evidence_id="metric-01",
            service_id="payments-db",
            event_time_utc=ts("2030-04-15T14:06:00Z"),
            source_available_at_utc=ts("2030-04-15T14:07:00Z"),
            observation_summary="request_latency_p95 = 1850.000000 ms",
            metric_name="request_latency_p95",
            measurement_value=Decimal("1850.000000"),
            measurement_unit="ms",
            source_name="metric_sample",
            source_record_id="metric-01",
        ),
        row(
            evidence_type="TRACE_SPAN",
            evidence_id="trace-late-01",
            service_id="payments-db",
            event_time_utc=ts("2030-04-15T14:15:00Z"),
            source_available_at_utc=ts(LATER_CUTOFF),
            observation_summary="late dependency span",
            source_name="trace_span",
            source_record_id="trace-late-01",
        ),
    ]


def adapter_for(
    rows: list[dict[str, object]],
    config: TimelineReadConfig | None = None,
    **source_options: object,
) -> TimelineObservationAdapter:
    source = FixtureTimelineSource(rows, **source_options)  # type: ignore[arg-type]
    return TimelineObservationAdapter(source, config)


def source_of(adapter: TimelineObservationAdapter) -> FixtureTimelineSource:
    return cast(FixtureTimelineSource, adapter._source)


def read(
    adapter: TimelineObservationAdapter,
    call_id: str = "call-01",
    *,
    scope: InvestigationScope | None = None,
    evidence_types: tuple[EvidenceType, ...] | None = None,
    service_ids: tuple[str, ...] | None = None,
    page_size: int = 50,
) -> TimelineEnvelope:
    return adapter.read(
        scope=scope or scope_at(),
        args=TimelineQueryArgs(
            evidence_types=evidence_types, service_ids=service_ids, page_size=page_size
        ),
        call_id=call_id,
        created_at_utc=ts(CREATED),
    )


class LeakySource:
    """Returns unfiltered rows to prove the adapter checks them again."""

    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows
        self.calls = 0

    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata:
        return SnapshotMetadata(SnapshotState.PUBLISHED, "sn1_fixture", len(self.rows))

    def fetch(
        self, fetch: TimelineFetch, scope_service_ids: tuple[str, ...]
    ) -> list[dict[str, object]]:
        self.calls += 1
        return self.rows


def test_envelope_hashes_match_published_worked_investigation() -> None:
    envelope = read(
        adapter_for(contract_rows()),
        "call-01",
        evidence_types=(
            EvidenceType.ALERT_EVENT,
            EvidenceType.METRIC,
            EvidenceType.TRACE_SPAN,
        ),
    )
    assert envelope.result_envelope_sha256 == (
        "env1_7fe62d452e3b3df06080805424d61455dd3525156228e6f9f5ab3e558c34bdb0"
    )
    assert envelope.status is ToolStatus.HIT
    assert envelope.counts.gaps == ("TRACE_SPAN",)
    assert envelope.counts.excluded["not_yet_available"] == 1


def test_envelope_hash_matches_published_missing_telemetry_case() -> None:
    envelope = read(
        adapter_for(contract_rows()),
        "call-03",
        evidence_types=(EvidenceType.LOG, EvidenceType.TRACE_SPAN),
    )
    assert envelope.result_envelope_sha256 == (
        "env1_1e5954760743e2adb77285a1ff008c89e036fa22c2b09acb88bdb5468f2a4b85"
    )
    assert envelope.status is ToolStatus.EMPTY
    assert envelope.reason_codes == (ReasonCode.NO_OBSERVATIONS_IN_WINDOW,)


def test_envelope_hash_matches_published_later_cutoff_case() -> None:
    later_rows = [
        dict(item, diagnostic_cutoff_utc=ts(LATER_CUTOFF))
        for item in contract_rows()[2:]
    ]
    envelope = read(
        adapter_for(later_rows),
        "call-05",
        scope=scope_at(LATER_CUTOFF),
        evidence_types=(EvidenceType.TRACE_SPAN,),
    )
    assert envelope.result_envelope_sha256 == (
        "env1_d08875833911f8b0ae13e342d406536bf6bc3b7b55df3bae7a7c415574ea3a73"
    )
    assert envelope.status is ToolStatus.HIT


def test_observation_keys_match_published_example() -> None:
    envelope = read(
        adapter_for(contract_rows()),
        evidence_types=(
            EvidenceType.ALERT_EVENT,
            EvidenceType.METRIC,
            EvidenceType.TRACE_SPAN,
        ),
    )
    assert [item.evidence_key for item in envelope.evidence] == [
        "obs1_1b53645ca033236e85644ab1a970dd30334981847ef45460cba9ad1772fcc1bc",
        "obs1_f197e6c73001bf424bbf22b51c6bf935d89b16afebeb6f38cc3aba21a4378c04",
    ]
    later_rows = [
        dict(item, diagnostic_cutoff_utc=ts(LATER_CUTOFF))
        for item in contract_rows()[2:]
    ]
    later = read(
        adapter_for(later_rows),
        scope=scope_at(LATER_CUTOFF),
        evidence_types=(EvidenceType.TRACE_SPAN,),
    )
    assert later.evidence[0].evidence_key == (
        "obs1_8efb80c69d92f35bf7c3dbb3dd85676bdf50be14c650fe58d6453c0706a61b83"
    )


def test_observation_carries_source_lineage_and_ignores_ingest_time() -> None:
    envelope = read(adapter_for(contract_rows()))
    observation = envelope.evidence[0]
    assert observation.source_name == "alert_event"
    assert observation.source_record_id == "alert-01"
    assert observation.source_batch_id == "batch-demo-01"
    assert observation.payload_sha256 == "a" * 64
    assert observation.business_sha256 == "b" * 64
    assert observation.ingested_at_utc == ts(CREATED)
    assert observation.measurement_value is None
    assert envelope.evidence[1].measurement_value == "1850.000000"


def test_availability_equal_to_cutoff_is_eligible_and_later_row_is_excluded() -> None:
    rows = [
        row(
            evidence_id="equal",
            source_available_at_utc=ts(CUTOFF),
            event_time_utc=ts("2030-04-15T14:06:00Z"),
        ),
        row(
            evidence_id="later",
            source_available_at_utc=ts("2030-04-15T14:20:01Z"),
            event_time_utc=ts("2030-04-15T14:07:00Z"),
        ),
    ]
    envelope = read(adapter_for(rows))
    assert [item.evidence_id for item in envelope.evidence] == ["equal"]
    assert envelope.counts.excluded["not_yet_available"] == 1


def test_window_half_open_boundaries_exclude_end_but_keep_start() -> None:
    rows = [
        row(
            evidence_type="INCIDENT_EVENT",
            evidence_id="at-start",
            service_id=None,
            event_time_utc=ts("2030-04-15T14:00:00Z"),
        ),
        row(
            evidence_type="INCIDENT_EVENT",
            evidence_id="at-end",
            service_id=None,
            event_time_utc=ts("2030-04-15T14:30:00Z"),
        ),
        row(
            evidence_type="INCIDENT_EVENT",
            evidence_id="before",
            service_id=None,
            event_time_utc=ts("2030-04-15T13:59:59Z"),
        ),
    ]
    envelope = read(adapter_for(rows))
    assert [item.evidence_id for item in envelope.evidence] == ["at-start"]
    assert envelope.counts.excluded["out_of_window"] == 2


def test_adapter_rechecks_incident_environment_and_service_membership() -> None:
    rows = [
        row(evidence_id="other-incident", incident_id="inc-other-01"),
        row(evidence_id="other-environment", environment_id="prod-us1"),
        row(evidence_id="other-service", service_id="search-api"),
        row(evidence_id="eligible"),
    ]
    source = LeakySource(rows)
    adapter = TimelineObservationAdapter(cast(TimelineSource, source))
    envelope = read(adapter)
    assert [item.evidence_id for item in envelope.evidence] == ["eligible"]
    assert envelope.counts.excluded["out_of_scope"] == 3
    assert source.calls == 1


def test_requested_service_subset_is_applied_and_unknown_service_is_denied() -> None:
    adapter = adapter_for(contract_rows())
    envelope = read(adapter, service_ids=("payments-db",))
    assert source_of(adapter).fetch_calls[0].service_ids == ("payments-db",)
    assert [item.service_id for item in envelope.evidence] == ["payments-db"]
    denied = adapter.read_from_mapping(
        scope=scope_at(),
        args_mapping={"service_ids": ["search-api"]},
        call_id="call-out-of-scope",
        created_at_utc=ts(CREATED),
    )
    assert denied.status is ToolStatus.ERROR
    assert denied.reason_codes == (ReasonCode.SCOPE_DENIED,)
    assert source_of(adapter).snapshot_calls == 1
    assert len(source_of(adapter).fetch_calls) == 1


def test_empty_telemetry_is_a_gap_not_a_zero_value() -> None:
    rows = [
        row(
            evidence_type="TRACE_SPAN",
            evidence_id="late",
            source_available_at_utc=ts(LATER_CUTOFF),
        )
    ]
    envelope = read(adapter_for(rows), evidence_types=(EvidenceType.LOG,))
    assert envelope.status is ToolStatus.EMPTY
    assert envelope.evidence == ()
    assert envelope.counts.gaps == ("LOG",)
    assert envelope.counts.returned == 0
    assert all(count == 0 for count in envelope.counts.by_evidence_type.values())


def test_unpublished_snapshot_and_fingerprint_drift_stop_before_fetch() -> None:
    unpublished = adapter_for(contract_rows(), state=SnapshotState.NOT_PUBLISHED)
    envelope = read(unpublished)
    assert envelope.status is ToolStatus.ERROR
    assert envelope.reason_codes == (ReasonCode.SNAPSHOT_NOT_PUBLISHED,)
    assert source_of(unpublished).fetch_calls == []
    config = TimelineReadConfig(expected_snapshot_sha256="sn1_expected")
    drifted = adapter_for(contract_rows(), config, snapshot_sha256="sn1_actual")
    drift = read(drifted)
    assert drift.status is ToolStatus.ERROR
    assert drift.reason_codes == (ReasonCode.SNAPSHOT_DRIFT,)
    assert source_of(drifted).fetch_calls == []


def test_read_error_envelopes_never_copy_raw_source_messages() -> None:
    secretish = "permission denied for user internal@example.invalid Bearer abc123"
    denied = adapter_for(contract_rows(), fetch_error=SourcePermissionDenied(secretish))
    envelope = read(denied)
    assert envelope.status is ToolStatus.ERROR
    assert envelope.reason_codes == (ReasonCode.READ_FAILED,)
    assert envelope.error_class == "PERMISSION_DENIED"
    assert secretish not in str(envelope.to_mapping())
    generic = adapter_for(contract_rows(), fetch_error=RuntimeError("Bearer abc123"))
    assert read(generic).error_class == "SOURCE_ERROR"
    timeout = adapter_for(contract_rows(), snapshot_error=SourceTimedOut("timed out"))
    assert read(timeout).reason_codes == (ReasonCode.TIMEOUT,)


def test_snapshot_drift_exception_maps_to_snapshot_drift_reason() -> None:
    adapter = adapter_for(contract_rows(), snapshot_error=SnapshotDrift("stale marker"))
    envelope = read(adapter)
    assert envelope.reason_codes == (ReasonCode.SNAPSHOT_DRIFT,)
    assert "stale marker" not in str(envelope.to_mapping())


def test_invalid_proposed_args_are_rejected_before_source_io() -> None:
    adapter = adapter_for(contract_rows())
    invalid: tuple[Mapping[str, object], ...] = (
        {"sql": "SELECT * FROM t", "page_size": 50},
        {"evidence_types": []},
        {"page_size": 0},
        {"page_size": True},
        {"cursor": 42},
        {"service_ids": []},
    )
    for args_mapping in invalid:
        envelope = adapter.read_from_mapping(
            scope=scope_at(),
            args_mapping=args_mapping,
            call_id="call-bad",
            created_at_utc=ts(CREATED),
        )
        assert envelope.status is ToolStatus.ERROR
        assert envelope.reason_codes == (ReasonCode.ARGS_INVALID,)
    assert source_of(adapter).snapshot_calls == 0
    assert source_of(adapter).fetch_calls == []


def test_tampered_and_cross_scope_cursors_are_rejected_without_fetch() -> None:
    adapter = adapter_for(contract_rows())
    foreign_cursor = encode_cursor(
        key_from_row(contract_rows()[0]), scope_at(LATER_CUTOFF).scope_sha256
    )
    for cursor in ("cur1_bogus.deadbeefdeadbeef", foreign_cursor):
        envelope = adapter.read_from_mapping(
            scope=scope_at(),
            args_mapping={"cursor": cursor},
            call_id="call-bad-cursor",
            created_at_utc=ts(CREATED),
        )
        assert envelope.status is ToolStatus.ERROR
        assert envelope.reason_codes == (ReasonCode.ARGS_INVALID,)
    assert source_of(adapter).fetch_calls == []


def test_generated_sql_contains_only_fixed_columns_and_named_parameters() -> None:
    sentinel = "'; DROP TABLE ai_incident_commander.gold_layer.incident_timeline; --"
    fetch = TimelineFetch(
        incident_id="inc-demo-01",
        environment_id="prod-eu1",
        diagnostic_cutoff_utc=ts(CUTOFF),
        window_start_utc=ts("2030-04-15T14:00:00Z"),
        window_end_utc=ts("2030-04-15T14:30:00Z"),
        evidence_types=(EvidenceType.ALERT_EVENT,),
        service_ids=(),
        limit=51,
    )
    statement, parameters = render_timeline_sql(fetch, ("checkout-api", "payments-db"))
    assert sentinel not in statement
    assert "DROP" not in statement
    select_block = statement.split("CASE")[0]
    for column in TIMELINE_COLUMNS:
        assert column in select_block
    assert ":incident_id" in statement and ":cutoff" in statement
    assert parameters["incident_id"] == "inc-demo-01"
    assert parameters["scope_service_0"] == "checkout-api"
    assert "LIMIT 51" in statement
    assert "not_yet_available" in statement and "out_of_window" in statement
    assert "out_of_scope" in statement
    identity = render_snapshot_identity_sql(10)
    assert "payload_sha256" in identity and "business_sha256" in identity
    assert "observation_summary" not in identity


def test_pagination_uses_opaque_scope_bound_cursor() -> None:
    rows = [
        row(evidence_id="a", event_time_utc=ts("2030-04-15T14:01:00Z")),
        row(evidence_id="b", event_time_utc=ts("2030-04-15T14:02:00Z")),
        row(evidence_id="c", event_time_utc=ts("2030-04-15T14:03:00Z")),
    ]
    adapter = adapter_for(rows)
    first = read(adapter, page_size=2)
    assert first.status is ToolStatus.HIT
    assert first.next_cursor is not None and first.next_cursor.startswith("cur1_")
    assert first.counts.gaps == ()
    assert decode_cursor(first.next_cursor, scope_at().scope_sha256).evidence_id == "b"
    with pytest.raises(ValueError):
        decode_cursor(first.next_cursor, scope_at(LATER_CUTOFF).scope_sha256)
    second = adapter.read(
        scope=scope_at(),
        args=TimelineQueryArgs(cursor=first.next_cursor, page_size=2),
        call_id="call-page-2",
        created_at_utc=ts(CREATED),
    )
    assert [item.evidence_id for item in second.evidence] == ["c"]
    assert second.next_cursor is None


def test_partial_page_does_not_claim_authoritative_gap() -> None:
    rows = [
        row(evidence_id="a", event_time_utc=ts("2030-04-15T14:01:00Z")),
        row(
            evidence_id="b",
            evidence_type="METRIC",
            metric_name="latency",
            measurement_value=Decimal("1.000000"),
            measurement_unit="ms",
            event_time_utc=ts("2030-04-15T14:02:00Z"),
        ),
    ]
    adapter = adapter_for(rows)
    first = read(
        adapter,
        page_size=1,
        evidence_types=(EvidenceType.ALERT_EVENT, EvidenceType.METRIC),
    )
    assert first.status is ToolStatus.HIT
    assert first.counts.gaps == ()
    assert first.limits.cursor_issued is True
    second = adapter.read(
        scope=scope_at(),
        args=TimelineQueryArgs(
            cursor=first.next_cursor,
            page_size=1,
            evidence_types=(EvidenceType.ALERT_EVENT, EvidenceType.METRIC),
        ),
        call_id="call-page-2",
        created_at_utc=ts(CREATED),
    )
    assert [item.evidence_type for item in second.evidence] == [EvidenceType.METRIC]
    assert second.counts.gaps == ("ALERT_EVENT",)


def test_tool_result_has_no_sql_citation_or_label_fields() -> None:
    envelope = read(adapter_for(contract_rows())).to_mapping()
    assert "sql" not in envelope and "citation_id" not in envelope
    assert "label" not in envelope and "rubric" not in envelope
    assert "root_cause" not in envelope
    first_observation = cast(list[dict[str, object]], envelope["evidence"])[0]
    assert "citation" not in first_observation
    assert "sql" not in first_observation


def test_page_cap_is_enforced_before_source_io_for_direct_adapter_calls() -> None:
    adapter = adapter_for(contract_rows())
    rejected = adapter.read_from_mapping(
        scope=scope_at(),
        args_mapping={"page_size": TIMELINE_PAGE_SIZE_CAP + 1},
        call_id="call-over-cap",
        created_at_utc=ts(CREATED),
    )
    assert rejected.status is ToolStatus.ERROR
    assert rejected.reason_codes == (ReasonCode.ARGS_INVALID,)
    assert rejected.error_class == "ARGS_INVALID"
    assert source_of(adapter).snapshot_calls == 0
    assert source_of(adapter).fetch_calls == []

    accepted = adapter.read_from_mapping(
        scope=scope_at(),
        args_mapping={},
        call_id="call-default-page",
        created_at_utc=ts(CREATED),
    )
    assert accepted.status is ToolStatus.HIT
    assert accepted.limits.page_size == TIMELINE_PAGE_SIZE_CAP
