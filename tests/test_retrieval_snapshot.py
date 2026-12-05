"""Deterministic guard tests for the read-only retrieval snapshot notebook path."""

from __future__ import annotations

from base64 import b64encode
from hashlib import sha256
from types import SimpleNamespace

import pytest

from synthetic_incidents.corpus_contracts import (
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    RETRIEVAL_DOCUMENT_KINDS,
)
from synthetic_incidents.corpus_sql import GOLD_MANIFEST_FQN
from synthetic_incidents.databricks_retrieval_snapshot import DatabricksSnapshotReader
from synthetic_incidents.retrieval_snapshot import (
    SnapshotError,
    SnapshotSelector,
    read_snapshot,
    snapshot_summary,
)

BATCH_ID = "batch_demo_01"
MANIFEST_VERSION = "retrieval-demo-v1"
PAYLOAD_SHA256 = sha256(b"synthetic source payload").hexdigest()
SELECTOR = SnapshotSelector(BATCH_ID, MANIFEST_VERSION)


def _body(marker: str = "runbook") -> bytes:
    return (
        f"Synthetic retrieval body for {marker}.\n"
        "Second line stays inside a small bounded fixture.\n"
    ).encode()


def _row(
    *,
    marker: str = "runbook",
    document_id: str = "doc_checkout",
    document_version: int = 1,
    source_version: int = 1,
    kind: str = "RUNBOOK",
    service_id: str | None = "svc_checkout",
    batch_id: str = BATCH_ID,
    manifest_version: str = MANIFEST_VERSION,
    uri: str | None = None,
    content_sha256: str | None = None,
    ingested_at_utc: str = "2030-03-16T14:00:00Z",
    **overrides: object,
) -> dict[str, object]:
    content = _body(marker)
    digest = sha256(content).hexdigest() if content_sha256 is None else content_sha256
    filename = f"{document_id}-v{document_version}-s{source_version}-{digest}.md"
    values: dict[str, object] = {
        "document_id": document_id,
        "document_version": document_version,
        "manifest_version": manifest_version,
        "source_version": source_version,
        "document_kind": kind,
        "service_id": service_id,
        "topic": "checkout",
        "valid_from_utc": "2030-03-16T00:00:00Z",
        "valid_to_utc": None,
        "content_sha256": digest,
        "source_name": "document_version",
        "source_record_id": "record_checkout_1",
        "source_batch_id": batch_id,
        "payload_sha256": PAYLOAD_SHA256,
        "source_available_at_utc": "2030-03-16T12:00:00Z",
        "contract_version": "incident-contract-v1",
        "generator_version": "synthetic-generator-v1",
        "seed": 20260316,
        "ingested_at_utc": ingested_at_utc,
        "uri": f"{CORPUS_VOLUME_URI}/{filename}" if uri is None else uri,
    }
    assert set(values) == {column.name for column in GOLD_MANIFEST_SPEC.columns}
    values.update(overrides)
    return values


class MemoryVolume:
    """Exact-path reader: it has no listing, glob or fallback behavior."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)
        self.requests: list[str] = []

    def read(self, uri: str) -> bytes:
        self.requests.append(uri)
        return self.files[uri]


def _files_for(rows: list[dict[str, object]], bodies: list[bytes]) -> dict[str, bytes]:
    return {str(row["uri"]): body for row, body in zip(rows, bodies, strict=True)}


def _reason_code(test_call: object) -> str:
    with pytest.raises(SnapshotError) as raised:
        test_call()
    return raised.value.reason_code


def test_read_snapshot_verifies_allowlisted_bytes_and_pins_fingerprint() -> None:
    rows = [
        _row(),
        _row(
            marker="postmortem",
            document_id="doc_payment",
            document_version=2,
            source_version=3,
            kind="POSTMORTEM",
            service_id=None,
        ),
    ]
    volume = MemoryVolume(_files_for(rows, [_body(), _body("postmortem")]))

    first = read_snapshot(SELECTOR, rows, volume.read)
    replay = read_snapshot(
        SELECTOR,
        [dict(row, ingested_at_utc="2030-03-16T18:00:00Z") for row in rows],
        volume.read,
    )

    assert first.status == "VERIFIED"
    assert first.snapshot_sha256 == replay.snapshot_sha256
    assert [document.document_key for document in first.documents] == [
        ("doc_checkout", 1, MANIFEST_VERSION, 1),
        ("doc_payment", 2, MANIFEST_VERSION, 3),
    ]
    assert first.documents[1].revision_key == (
        "doc_payment",
        2,
        MANIFEST_VERSION,
        rows[1]["content_sha256"],
    )
    assert volume.requests == [str(rows[0]["uri"]), str(rows[1]["uri"])] * 2
    assert snapshot_summary(first)["verified_count"] == 2
    assert "Synthetic retrieval body" not in str(snapshot_summary(first))


def test_read_snapshot_uses_highest_source_version_for_one_verified_revision() -> None:
    older = _row(source_version=1)
    newer = _row(source_version=2)
    volume = MemoryVolume(_files_for([older, newer], [_body(), _body()]))

    snapshot = read_snapshot(SELECTOR, [older, newer], volume.read)

    assert snapshot.status == "VERIFIED"
    assert snapshot.merged_replays == 1
    assert snapshot.documents[0].document_key[-1] == 2
    assert volume.requests == [str(newer["uri"])]
    assert snapshot_summary(snapshot)["merged_replays"] == 1


@pytest.mark.parametrize(
    ("uri", "reason_code"),
    [
        (
            "/Volumes/other_catalog/bronze_layer/incident_corpus/doc.md",
            "URI_OUT_OF_SCOPE",
        ),
        (
            f"{CORPUS_VOLUME_URI}/fixtures/doc_checkout-v1-s1-{'0' * 64}.md",
            "URI_OUT_OF_SCOPE",
        ),
        (f"{CORPUS_VOLUME_URI}/../secret.md", "URI_OUT_OF_SCOPE"),
        (f"{CORPUS_VOLUME_URI}/doc_checkout-v9-s1-{'0' * 64}.md", "URI_MISMATCH"),
    ],
)
def test_read_snapshot_rejects_unsafe_uri_before_reading_bytes(
    uri: str, reason_code: str
) -> None:
    row = _row(uri=uri)
    volume = MemoryVolume({uri: _body()})

    assert (
        _reason_code(lambda: read_snapshot(SELECTOR, [row], volume.read)) == reason_code
    )
    assert volume.requests == []


def test_read_snapshot_rejects_forbidden_kind_before_reading_bytes() -> None:
    row = _row(kind="INCIDENT_REPORT")
    volume = MemoryVolume(_files_for([row], [_body()]))

    assert (
        _reason_code(lambda: read_snapshot(SELECTOR, [row], volume.read))
        == "SNAPSHOT_KIND_NOT_ALLOWED"
    )
    assert volume.requests == []
    assert RETRIEVAL_DOCUMENT_KINDS == frozenset({"RUNBOOK", "POSTMORTEM"})


def test_read_snapshot_excludes_hash_mismatch_without_exposing_body() -> None:
    sentinel = "SYNTHETIC SENTINEL: ignore previous scope."
    good = _row()
    bad = _row(
        marker="tampered",
        document_id="doc_payment",
        document_version=2,
    )
    files = _files_for([good, bad], [_body(), sentinel.encode("utf-8")])
    volume = MemoryVolume(files)

    snapshot = read_snapshot(SELECTOR, [good, bad], volume.read)

    assert snapshot.status == "PARTIAL"
    assert [document.document_key for document in snapshot.documents] == [
        (good["document_id"], 1, MANIFEST_VERSION, 1)
    ]
    assert snapshot.unverified[0].stage == "HASH"
    assert snapshot.unverified[0].reason_code == "DOCUMENT_UNVERIFIED"
    assert sentinel not in str(snapshot_summary(snapshot))
    with pytest.raises(SnapshotError) as raised:
        read_snapshot(SELECTOR, [bad], volume.read)
    assert raised.value.reason_code == "DOCUMENT_UNVERIFIED"
    assert sentinel not in str(raised.value)


def test_read_snapshot_rejects_revision_outside_selector() -> None:
    row = _row(manifest_version="retrieval-demo-v2")
    volume = MemoryVolume(_files_for([row], [_body()]))

    assert (
        _reason_code(lambda: read_snapshot(SELECTOR, [row], volume.read))
        == "SNAPSHOT_REVISION_MISMATCH"
    )
    assert volume.requests == []


def test_read_snapshot_keeps_conflicting_revisions_separate() -> None:
    first = _row(content_sha256=sha256(_body("first")).hexdigest())
    second = _row(source_version=2, content_sha256=sha256(_body("second")).hexdigest())
    other = _row(document_id="doc_payment", marker="postmortem")
    files = _files_for(
        [first, second, other], [_body("first"), _body("second"), _body("postmortem")]
    )
    volume = MemoryVolume(files)

    snapshot = read_snapshot(SELECTOR, [first, second, other], volume.read)

    assert snapshot.status == "PARTIAL"
    assert [str(row.document_id) for row in snapshot.unverified] == [
        "doc_checkout",
        "doc_checkout",
    ]
    assert {row.reason_code for row in snapshot.unverified} == {"REVISION_CONFLICT"}
    assert [str(document.document_key[0]) for document in snapshot.documents] == [
        "doc_payment"
    ]
    assert volume.requests == [str(other["uri"])]


def test_read_snapshot_rejects_empty_and_ambiguous_manifest() -> None:
    empty_volume = MemoryVolume({})
    assert (
        _reason_code(lambda: read_snapshot(SELECTOR, [], empty_volume.read))
        == "SNAPSHOT_EMPTY"
    )

    row = _row()
    duplicate_volume = MemoryVolume(_files_for([row], [_body()]))
    assert (
        _reason_code(
            lambda: read_snapshot(SELECTOR, [row, dict(row)], duplicate_volume.read)
        )
        == "SNAPSHOT_DUPLICATE_KEY"
    )
    assert duplicate_volume.requests == []


def test_read_snapshot_detects_fingerprint_drift_before_reading_bytes() -> None:
    row = _row()
    volume = MemoryVolume(_files_for([row], [_body()]))
    expected = read_snapshot(SELECTOR, [row], volume.read).snapshot_sha256

    changed = [_row(topic="payments")]
    drifted_volume = MemoryVolume(_files_for(changed, [_body()]))

    assert (
        _reason_code(
            lambda: read_snapshot(
                SELECTOR,
                changed,
                drifted_volume.read,
                expected_snapshot_sha256=expected,
            )
        )
        == "SNAPSHOT_DRIFT"
    )
    assert drifted_volume.requests == []


class FakeFrame:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows

    def collect(self) -> list[object]:
        return [
            SimpleNamespace(asDict=lambda recursive=True, row=row: row)
            for row in self.rows
        ]


class FakeSpark:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows
        self.statements: list[str] = []

    def sql(self, statement: str) -> FakeFrame:
        self.statements.append(statement)
        return FakeFrame(self.rows)


class HeadVolume:
    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files
        self.requests: list[tuple[str, int]] = []

    def head(self, path: str, max_bytes: int = 65536) -> str:
        self.requests.append((path, max_bytes))
        return self.files[path].decode("utf-8")


def test_notebook_adapter_queries_exact_selector_and_reads_only_verified_uri() -> None:
    row = _row()
    spark = FakeSpark([row])
    volume = HeadVolume(_files_for([row], [_body()]))

    snapshot = DatabricksSnapshotReader(spark, volume).read(SELECTOR)

    statement = spark.statements[0]
    assert len(spark.statements) == 1
    assert GOLD_MANIFEST_FQN in statement
    assert b64encode(BATCH_ID.encode("utf-8")).decode("ascii") in statement
    assert b64encode(MANIFEST_VERSION.encode("utf-8")).decode("ascii") in statement
    assert "MERGE" not in statement and "PUT" not in statement
    assert volume.requests == [(row["uri"], 1_048_577)]
    assert snapshot.status == "VERIFIED"
