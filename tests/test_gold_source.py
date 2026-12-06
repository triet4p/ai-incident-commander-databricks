"""Behavior checks for Spark timestamp normalization at the Gold source boundary.

The fake session mimics PySpark's duck-typed ``sql(statement, args=...)`` and
``Row.asDict()`` shape.  It runs no Spark, Databricks service, model or network
call; every row is synthetic and inline.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import cast

import pytest

from incident_investigation import spark_timestamp
from incident_investigation.envelope import ReasonCode, TimelineEnvelope, ToolStatus
from incident_investigation.evidence import EvidenceType, SnapshotState
from incident_investigation.gold_query import TimelineFetch
from incident_investigation.gold_source import (
    FixtureTimelineSource,
    SourceTimestampContextError,
    SparkTimelineSource,
)
from incident_investigation.scope import InvestigationScope
from incident_investigation.spark_timestamp import (
    TimestampContextError,
    spark_value_to_utc,
    verify_utc_session,
)
from incident_investigation.timeline_tool import (
    TimelineObservationAdapter,
    TimelineQueryArgs,
)

CUTOFF = "2030-04-15T14:20:00Z"
CREATED = "2030-04-15T14:45:00Z"
INCIDENT_ID = "inc-demo-01"
ENVIRONMENT_ID = "prod-eu1"
WINDOW_START = "2030-04-15T14:00:00Z"
WINDOW_END = "2030-04-15T14:30:00Z"


@pytest.fixture(autouse=True)
def simulated_utc_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fix the driver-side variable; one test overrides it to a local zone."""
    monkeypatch.setattr(spark_timestamp, "driver_is_utc", lambda: True)


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def scope() -> InvestigationScope:
    return InvestigationScope.from_mapping(
        {
            "affected_service_id": "checkout-api",
            "batch_id": "batch-demo-01",
            "diagnostic_cutoff_utc": CUTOFF,
            "environment_id": ENVIRONMENT_ID,
            "incident_id": INCIDENT_ID,
            "investigation_id": "inv-01",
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
            "window_end_utc": WINDOW_END,
            "window_start_utc": WINDOW_START,
        }
    )


def row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "incident_id": INCIDENT_ID,
        "diagnostic_cutoff_utc": ts(CUTOFF),
        "evidence_type": "ALERT_EVENT",
        "evidence_id": "alert-01",
        "source_version": 1,
        "environment_id": ENVIRONMENT_ID,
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


def identity_row(values: Mapping[str, object]) -> dict[str, object]:
    return {
        name: values[name]
        for name in (
            "incident_id",
            "diagnostic_cutoff_utc",
            "evidence_type",
            "evidence_id",
            "source_version",
            "payload_sha256",
            "business_sha256",
        )
    }


def as_naive_row(values: Mapping[str, object]) -> dict[str, object]:
    """Emulate PySpark's naive driver-local wall clock on a UTC-equivalent driver."""
    return {
        name: (
            cast(datetime, value).astimezone(UTC).replace(tzinfo=None)
            if isinstance(value, datetime)
            else value
        )
        for name, value in values.items()
    }


class FakeRow:
    def __init__(self, values: Mapping[str, object]) -> None:
        self._values = dict(values)

    def asDict(self) -> dict[str, object]:
        return dict(self._values)


class FakeResult:
    def __init__(self, rows: Sequence[Mapping[str, object]]) -> None:
        self._rows = [FakeRow(item) for item in rows]

    def collect(self) -> list[FakeRow]:
        return self._rows


class FakeConf:
    def __init__(self, zone: str = "UTC") -> None:
        self._zone = zone

    def get(self, key: str) -> str:
        if key != "spark.sql.session.timeZone":
            raise KeyError(key)
        return self._zone


class FakeSession:
    """One result set per call: count, identity rows, then the fetched rows."""

    def __init__(
        self, results: Sequence[Sequence[Mapping[str, object]]], zone: str = "UTC"
    ) -> None:
        self.conf = FakeConf(zone)
        self._results = [list(result) for result in results]
        self.calls: list[tuple[str, dict[str, object]]] = []

    def sql(self, statement: str, *, args: Mapping[str, object]) -> FakeResult:
        self.calls.append((statement, dict(args)))
        index = min(len(self.calls) - 1, len(self._results) - 1)
        return FakeResult(self._results[index])


class FailingSession:
    def __init__(self) -> None:
        self.conf = FakeConf()

    def sql(self, statement: str, *, args: Mapping[str, object]) -> FakeResult:
        raise RuntimeError("sentinel bearer-like permission detail")


def spark_source(
    rows: Sequence[Mapping[str, object]], *, zone: str = "UTC"
) -> SparkTimelineSource:
    results = (
        [{"row_count": len(rows)}],
        [identity_row(item) for item in rows],
        rows,
    )
    return SparkTimelineSource(FakeSession(results, zone))


def read(adapter: TimelineObservationAdapter) -> TimelineEnvelope:
    return adapter.read(
        scope=scope(),
        args=TimelineQueryArgs(evidence_types=None, service_ids=None, page_size=50),
        call_id="call-spark-01",
        created_at_utc=ts(CREATED),
    )


def test_spark_snapshot_state_accepts_naive_timestamps_and_matches_aware_digest() -> (
    None
):
    aware = row()
    naive_state = spark_source([as_naive_row(aware)]).snapshot_state(
        INCIDENT_ID, ts(CUTOFF)
    )
    aware_state = spark_source([aware]).snapshot_state(INCIDENT_ID, ts(CUTOFF))
    fixture_state = FixtureTimelineSource([aware]).snapshot_state(
        INCIDENT_ID, ts(CUTOFF)
    )
    assert naive_state.state is SnapshotState.PUBLISHED
    assert (
        naive_state.snapshot_sha256
        == aware_state.snapshot_sha256
        == fixture_state.snapshot_sha256
    )


def test_spark_fetch_preserves_as_of_and_window_classification_for_naive_rows() -> None:
    eligible = row()
    late = row(
        evidence_id="late-01",
        source_available_at_utc=ts("2030-04-15T14:21:00Z"),
    )
    out_of_window = row(
        evidence_id="early-01",
        event_time_utc=ts("2030-04-15T13:59:59Z"),
    )
    rows = [eligible, late, out_of_window]
    naive_result = read(
        TimelineObservationAdapter(spark_source([as_naive_row(r) for r in rows]))
    )
    aware_result = read(TimelineObservationAdapter(spark_source(rows)))
    assert naive_result.status is ToolStatus.HIT
    assert naive_result.status == aware_result.status
    assert naive_result.counts.excluded == aware_result.counts.excluded
    assert naive_result.counts.excluded["not_yet_available"] == 1
    assert naive_result.counts.excluded["out_of_window"] == 1
    assert [item.evidence_key for item in naive_result.evidence] == [
        item.evidence_key for item in aware_result.evidence
    ]
    assert naive_result.evidence[0].mapping()["event_time_utc"] == (
        "2030-04-15T14:05:00Z"
    )


def test_spark_aware_offsets_share_instant_digest_and_observation_key() -> None:
    offset = timezone(timedelta(hours=2))
    offset_row = row(
        diagnostic_cutoff_utc=ts(CUTOFF).astimezone(offset),
        event_time_utc=ts("2030-04-15T14:05:00Z").astimezone(offset),
        source_available_at_utc=ts("2030-04-15T14:05:30Z").astimezone(offset),
        ingested_at_utc=ts(CREATED).astimezone(offset),
    )
    digest_source = spark_source([offset_row])
    assert digest_source.snapshot_state(INCIDENT_ID, ts(CUTOFF)) == spark_source(
        [row()]
    ).snapshot_state(INCIDENT_ID, ts(CUTOFF))
    aware_result = read(TimelineObservationAdapter(spark_source([offset_row])))
    fixture_result = read(TimelineObservationAdapter(FixtureTimelineSource([row()])))
    assert [item.evidence_key for item in aware_result.evidence] == [
        item.evidence_key for item in fixture_result.evidence
    ]
    assert aware_result.evidence[0].mapping()["event_time_utc"] == (
        "2030-04-15T14:05:00Z"
    )


def test_spark_non_timestamp_values_are_unchanged_by_normalization() -> None:
    metric = as_naive_row(
        row(
            measurement_value=Decimal("1850.000000"),
            measurement_unit="ms",
            metric_name="request_latency_p95",
        )
    )
    fetch = TimelineFetch(
        incident_id=INCIDENT_ID,
        environment_id=ENVIRONMENT_ID,
        diagnostic_cutoff_utc=ts(CUTOFF),
        window_start_utc=ts(WINDOW_START),
        window_end_utc=ts(WINDOW_END),
        evidence_types=(EvidenceType.ALERT_EVENT,),
        service_ids=(),
        limit=2,
    )
    fetched = SparkTimelineSource(FakeSession([[metric]])).fetch(
        fetch, ("checkout-api",)
    )
    assert fetched[0]["measurement_value"] == Decimal("1850.000000")
    assert fetched[0]["seed"] == 42
    assert fetched[0]["observation_summary"] == "state = FIRING"
    assert isinstance(fetched[0]["event_time_utc"], datetime)
    assert fetched[0]["event_time_utc"].tzinfo is UTC  # type: ignore[union-attr]


@pytest.mark.parametrize(
    ("zone", "is_utc"),
    [
        ("UTC", True),
        ("Etc/UTC", True),
        ("+00:00", True),
        ("GMT", True),
        ("America/Los_Angeles", False),
        ("+07:00", False),
        ("", False),
    ],
)
def test_session_timezone_verification_rejects_every_non_utc_form(
    zone: str, is_utc: bool
) -> None:
    session = FakeSession([], zone)
    if is_utc:
        verify_utc_session(session)
    else:
        with pytest.raises(TimestampContextError):
            verify_utc_session(session)


def test_naive_value_without_verified_driver_is_not_labelled_utc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spark_timestamp, "driver_is_utc", lambda: False)
    session = FakeSession([[{"row_count": 1}], [identity_row(row())]])
    source = SparkTimelineSource(session)
    with pytest.raises(SourceTimestampContextError):
        source.snapshot_state(INCIDENT_ID, ts(CUTOFF))
    assert session.calls == []
    envelope = read(TimelineObservationAdapter(source))
    assert envelope.status is ToolStatus.ERROR
    assert envelope.reason_codes == (ReasonCode.READ_FAILED,)
    assert envelope.error_class == "TIMEZONE_UNVERIFIED"
    assert envelope.counts.returned == 0
    assert "driver timezone" not in str(envelope.to_mapping())


def test_non_utc_session_fails_closed_with_sanitized_error() -> None:
    session = FakeSession([[{"row_count": 1}]], zone="America/Los_Angeles")
    source = SparkTimelineSource(session)
    envelope = read(TimelineObservationAdapter(source))
    assert envelope.status is ToolStatus.ERROR
    assert envelope.reason_codes == (ReasonCode.READ_FAILED,)
    assert envelope.error_class == "TIMEZONE_UNVERIFIED"
    assert session.calls == []
    assert "America/Los_Angeles" not in str(envelope.to_mapping())


def test_missing_session_configuration_fails_closed() -> None:
    source = SparkTimelineSource(object())
    with pytest.raises(SourceTimestampContextError):
        source.snapshot_state(INCIDENT_ID, ts(CUTOFF))


def test_source_exception_still_returns_read_failed_without_evidence() -> None:
    envelope = read(TimelineObservationAdapter(SparkTimelineSource(FailingSession())))
    assert envelope.status is ToolStatus.ERROR
    assert envelope.reason_codes == (ReasonCode.READ_FAILED,)
    assert envelope.error_class == "SOURCE_ERROR"
    assert envelope.counts.returned == 0
    assert "sentinel" not in str(envelope.to_mapping())


def test_pure_values_keep_their_identity_during_conversion() -> None:
    marker = object()
    assert spark_value_to_utc(marker) is marker
    assert spark_value_to_utc(None) is None
    assert spark_value_to_utc(7) == 7
