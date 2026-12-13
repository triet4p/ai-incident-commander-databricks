"""Local contracts for the cross-session checkpoint record and store."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from incident_investigation.checkpoint_store import (
    CheckpointRejected,
    Hypothesis,
    LakebaseCheckpointStore,
    RefCandidate,
    StoreUnavailable,
    build_record,
    classify_record,
    payload_bytes_of,
    record_sha256_of,
    ref_from_delivery_record,
    ref_matches_record,
    select_refs,
)
from incident_investigation.delivery import DeliveryRecord
from incident_investigation.scope import InvestigationScope

_CREATED = datetime(2030, 4, 15, 12, 0, tzinfo=UTC)
_HEX = "a" * 64


def _scope() -> InvestigationScope:
    return InvestigationScope.from_mapping(
        {
            "scope_policy_version": "investigation-scope-v1",
            "investigation_id": "inv-test-1",
            "incident_id": "incident-test-1",
            "environment_id": "synthetic-production",
            "affected_service_id": "checkout-api",
            "service_scope": ["checkout-api", "search-api"],
            "window_start_utc": "2030-04-15T11:00:00Z",
            "window_end_utc": "2030-04-15T13:00:00Z",
            "diagnostic_cutoff_utc": "2030-04-15T12:30:00Z",
            "batch_id": "batch-test",
            "manifest_version": "manifest-test-v1",
            "retrieval_snapshot_sha256": _HEX,
            "retrieval_engine": {
                "schema": "retrieval-engine-v1",
                "kind": "LOCAL_CHUNK",
                "id": "local-lexical-chunk-v1",
                "config_sha256": "b" * 64,
            },
            "unit_config_sha256": "c" * 64,
            "ranking_config_sha256": "d" * 64,
            "validity_policy": "CURRENT_AT_AS_OF",
            "native_retrieval": False,
        }
    )


def _delivery(key: str) -> DeliveryRecord:
    return DeliveryRecord(
        scope_sha256=_scope().scope_sha256,
        evidence_key=key,
        citation_id="cit1_" + "e" * 64,
        envelope_sha256="env1_" + "f" * 64,
        source_call_id="call-test",
        document_key=("doc-1", "v1", "manifest-test-v1", "src-1"),
        content_sha256=_HEX,
        uri="dbfs:/documents/doc-1",
        byte_start=0,
        byte_end=128,
        chunk_text_sha256="9" * 64,
        source_available_at_utc="2030-04-15T11:00:00Z",
        valid_from_utc="2030-04-15T00:00:00Z",
        valid_to_utc=None,
        validity_state="CURRENT",
    )


def _record(ttl: int = 3600) -> dict[str, object]:
    refs, excluded = select_refs(
        [RefCandidate(record=_delivery("ev-1"), first_turn_index=0, support_count=1)]
    )
    assert excluded == 0
    return build_record(
        scope=_scope(),
        namespace_alias="lab-checkpoint",
        checkpoint_version=1,
        created_at_utc=_CREATED,
        ttl_seconds=ttl,
        refs=refs,
        hypotheses=(
            Hypothesis(
                hypothesis_key="hyp-1",
                statement="Synthetic hypothesis for the local contract test.",
                status="OPEN",
                evidence_keys=("ev-1",),
            ),
        ),
        excluded_ref_count=excluded,
    )


def test_built_record_classifies_fresh_inside_ttl() -> None:
    result = classify_record(
        _record(), scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=60),
    )
    assert result.state == "FOUND_FRESH"
    assert result.record is not None


def test_absent_and_expired_boundary_are_closed() -> None:
    assert classify_record(
        None, scope=_scope(), namespace_alias="lab-checkpoint", now_utc=_CREATED
    ).state == "ABSENT"
    at_expiry = classify_record(
        _record(), scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=3600),
    )
    assert (at_expiry.state, at_expiry.reason) == ("STALE", "EXPIRED")


def test_tampered_hash_and_scope_mismatch_never_fresh() -> None:
    record = _record()
    record["excluded_ref_count"] = 7
    tampered = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (tampered.state, tampered.reason) == ("STALE", "PROVENANCE_MISMATCH")

    other = _scope().model_copy(update={"incident_id": "incident-other"})
    wrong_scope = classify_record(
        _record(), scope=other, namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert wrong_scope.state == "STALE"
    assert wrong_scope.reason == "SCOPE_MISMATCH"


def test_extra_field_and_bad_version_are_stale() -> None:
    record = _record()
    record["unexpected"] = "x"
    extra = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (extra.state, extra.reason) == ("STALE", "INVALID_RECORD")

    record = _record()
    record["record_schema_version"] = "checkpoint-v99"
    record["record_sha256"] = record_sha256_of(record)
    versioned = classify_record(
        record, scope=_scope(), namespace_alias="lab-checkpoint",
        now_utc=_CREATED + timedelta(seconds=1),
    )
    assert (versioned.state, versioned.reason) == ("STALE", "VERSION_UNSUPPORTED")


def test_selection_order_cap_and_excluded_count() -> None:
    candidates = [
        RefCandidate(
            record=_delivery(f"ev-{index:02d}"),
            first_turn_index=0,
            support_count=index,
        )
        for index in range(18)
    ]
    refs, excluded = select_refs(candidates)
    assert excluded == 2
    assert [ref["evidence_key"] for ref in refs[:2]] == ["ev-17", "ev-16"]
    assert refs[0]["stored_order_index"] == 0


def test_writer_rejects_unknown_hypothesis_ref_and_overlimit() -> None:
    refs, _ = select_refs(
        [RefCandidate(record=_delivery("ev-1"), first_turn_index=0, support_count=0)]
    )
    with pytest.raises(CheckpointRejected, match="HYPOTHESIS_REF_UNKNOWN"):
        build_record(
            scope=_scope(), namespace_alias="lab-checkpoint", checkpoint_version=1,
            created_at_utc=_CREATED, ttl_seconds=60, refs=refs,
            hypotheses=(
                Hypothesis(
                    hypothesis_key="hyp-x", statement="x" * 10, status="OPEN",
                    evidence_keys=("ev-absent",),
                ),
            ),
            excluded_ref_count=0,
        )
    with pytest.raises(CheckpointRejected, match="HYPOTHESIS_LIMIT"):
        build_record(
            scope=_scope(), namespace_alias="lab-checkpoint", checkpoint_version=1,
            created_at_utc=_CREATED, ttl_seconds=60, refs=refs,
            hypotheses=tuple(
                Hypothesis(
                    hypothesis_key=f"hyp-{index}", statement="s" * 10, status="OPEN",
                    evidence_keys=("ev-1",),
                )
                for index in range(9)
            ),
            excluded_ref_count=0,
        )


def test_ref_projection_matches_fresh_delivery_binding() -> None:
    fresh = _delivery("ev-1")
    ref = ref_from_delivery_record(fresh, stored_order_index=0, support_count=1)
    assert ref_matches_record(ref, fresh)
    changed = fresh.__class__(
        **{**fresh.__dict__, "content_sha256": "0" * 64}
    )
    assert not ref_matches_record(ref, changed)


def test_payload_cap_is_enforced_at_build() -> None:
    assert payload_bytes_of(_record()) <= 65_536


class _FakeCursor:
    def __init__(self, connection: _FakeConnection) -> None:
        self.connection = connection
        self.rowcount = 0

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: object = None) -> None:
        self.connection.sql.append(sql)
        if sql.startswith("INSERT"):
            self.rowcount = self.connection.insert_rowcount

    def fetchone(self) -> object:
        return self.connection.row

    def fetchall(self) -> list[object]:
        return list(self.connection.rows)


class _FakeConnection:
    def __init__(self, row: object = None, insert_rowcount: int = 1) -> None:
        self.row = row
        self.rows: list[object] = []
        self.insert_rowcount = insert_rowcount
        self.sql: list[str] = []
        self.closed = False
        self.committed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed = True

    def close(self) -> None:
        self.closed = True


def test_store_read_current_maps_columns_and_absent() -> None:
    record = _record()
    from incident_investigation.checkpoint_store import _COLUMNS

    row = tuple(record[column] for column in _COLUMNS)
    connection = _FakeConnection(row=row)
    store = LakebaseCheckpointStore(lambda: connection)
    current = store.read_current("lab-checkpoint", "incident-test-1")
    assert current is not None and current["record_sha256"] == record["record_sha256"]
    assert connection.closed

    absent = LakebaseCheckpointStore(lambda: _FakeConnection())
    assert absent.read_current("lab-checkpoint", "incident-test-1") is None


def test_store_append_guards_expected_version() -> None:
    record = _record()
    connection = _FakeConnection(insert_rowcount=1)
    store = LakebaseCheckpointStore(lambda: connection)
    result = store.append(record, expected_current_version=0)
    assert result.appended and result.version == 1 and connection.committed

    conflict_conn = _FakeConnection(insert_rowcount=0)
    conflict = LakebaseCheckpointStore(lambda: conflict_conn).append(
        record, expected_current_version=0
    )
    assert not conflict.appended and conflict.reason == "VERSION_CONFLICT"

    wrong = LakebaseCheckpointStore(lambda: _FakeConnection()).append(
        record, expected_current_version=3
    )
    assert not wrong.appended and wrong.reason == "VERSION_CONFLICT"


def test_store_connect_failure_is_unavailable_not_absent() -> None:
    def broken() -> object:
        raise RuntimeError("credential mint failed")

    store = LakebaseCheckpointStore(broken)
    with pytest.raises(StoreUnavailable) as caught:
        store.read_current("lab-checkpoint", "incident-test-1")
    assert caught.value.stage == "connect"
