"""Read one manifest-selected retrieval snapshot without trusting unverified bytes."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

from .corpus_contracts import (
    CORPUS_DOCUMENT_TABLE,
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    MAX_CORPUS_DOCUMENT_BYTES,
    RETRIEVAL_DOCUMENT_KINDS,
)
from .serialization import canonical_json, format_utc

# ingested_at_utc is operational metadata and is deliberately absent from the
# snapshot fingerprint; every other manifest column is part of snapshot identity.
_FINGERPRINT_FIELDS = tuple(
    column.name
    for column in GOLD_MANIFEST_SPEC.columns
    if column.name != "ingested_at_utc"
)
_ALLOWED_FIELDS = frozenset(column.name for column in GOLD_MANIFEST_SPEC.columns)
_VOLUME_PREFIX = f"{CORPUS_VOLUME_URI}/"
_HEX_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_SAFE_DOCUMENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_OFFSET_SUFFIX = re.compile(r"(?:Z|[+-]\d{2}:?\d{2})\Z")


@dataclass(frozen=True)
class SnapshotSelector:
    """The only snapshot identity accepted by the reader."""

    batch_id: str
    manifest_version: str


class SnapshotError(RuntimeError):
    """A snapshot guard failed; the message never contains document content."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


@dataclass(frozen=True)
class VerifiedDocument:
    """Manifest metadata plus bytes that passed the hash and UTF-8 guards."""

    values: Mapping[str, object]
    uri: str
    content: bytes
    content_sha256: str

    @property
    def document_key(self) -> tuple[object, ...]:
        return tuple(self.values[name] for name in GOLD_MANIFEST_SPEC.business_key)

    @property
    def revision_key(self) -> tuple[object, ...]:
        return (
            self.values["document_id"],
            self.values["document_version"],
            self.values["manifest_version"],
            self.content_sha256,
        )


@dataclass(frozen=True)
class UnverifiedDocument:
    """A diagnostic record: identity and failure stage, never body or bytes."""

    document_id: str
    document_version: int
    stage: str
    reason_code: str


@dataclass(frozen=True)
class VerifiedSnapshot:
    """The verified part of one manifest snapshot and its deterministic identity."""

    selector: SnapshotSelector
    status: str
    snapshot_sha256: str
    documents: tuple[VerifiedDocument, ...]
    unverified: tuple[UnverifiedDocument, ...]
    merged_replays: int


def _invalid(reason_code: str, message: str) -> SnapshotError:
    return SnapshotError(reason_code, "SNAPSHOT", message)


def _text(values: Mapping[str, object], name: str) -> str:
    value = values.get(name)
    if not isinstance(value, str) or not value.strip():
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID",
            f"Manifest field {name} is missing or invalid",
        )
    return value


def _positive_int(values: Mapping[str, object], name: str) -> int:
    value = values.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID",
            f"Manifest field {name} is not a positive integer",
        )
    return value


def _digest(values: Mapping[str, object], name: str) -> str:
    value = _text(values, name)
    if _HEX_SHA256.fullmatch(value) is None:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID",
            f"Manifest field {name} is not a SHA-256 digest",
        )
    return value


def _utc_text(
    values: Mapping[str, object], name: str, *, nullable: bool = False
) -> str | None:
    value = values.get(name)
    if value is None and nullable:
        return None
    if isinstance(value, datetime):
        timestamp = value
    elif isinstance(value, str) and _OFFSET_SUFFIX.search(value):
        try:
            timestamp = datetime.fromisoformat(value)
        except ValueError as error:
            raise _invalid(
                "SNAPSHOT_PROVENANCE_INVALID",
                f"Manifest field {name} is not a UTC timestamp",
            ) from error
    else:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID", f"Manifest field {name} lacks a UTC offset"
        )
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID", f"Manifest field {name} lacks a UTC offset"
        )
    return format_utc(timestamp)


def _canonical_row(values: Mapping[str, object]) -> dict[str, object]:
    """Convert one manifest row to its signed identity fields, after provenance guards."""
    if set(values) != _ALLOWED_FIELDS:
        raise _invalid(
            "SNAPSHOT_SCHEMA_INVALID",
            "Manifest row does not match the fixed manifest schema",
        )

    document_id = _text(values, "document_id")
    if _SAFE_DOCUMENT_ID.fullmatch(document_id) is None:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID",
            "Document ID is not safe for a fixed-volume filename",
        )
    if _text(values, "source_name") != CORPUS_DOCUMENT_TABLE:
        raise _invalid(
            "SNAPSHOT_PROVENANCE_INVALID",
            "Manifest lineage does not point to document_version",
        )
    service_id = values.get("service_id")
    if service_id is not None and (
        not isinstance(service_id, str) or not service_id.strip()
    ):
        raise _invalid("SNAPSHOT_PROVENANCE_INVALID", "Manifest service_id is invalid")

    canonical: dict[str, object] = {}
    for name in _FINGERPRINT_FIELDS:
        if name in {"valid_from_utc", "valid_to_utc", "source_available_at_utc"}:
            canonical[name] = _utc_text(values, name, nullable=name == "valid_to_utc")
        elif name in {"document_version", "source_version"}:
            canonical[name] = _positive_int(values, name)
        elif name in {"content_sha256", "payload_sha256"}:
            canonical[name] = _digest(values, name)
        elif name == "seed":
            seed = values.get(name)
            if isinstance(seed, bool) or not isinstance(seed, int):
                raise _invalid(
                    "SNAPSHOT_PROVENANCE_INVALID",
                    "Manifest field seed is not an integer",
                )
            canonical[name] = seed
        elif name == "service_id":
            canonical[name] = service_id
        else:
            canonical[name] = _text(values, name)
    return canonical


def _validate_selector(selector: SnapshotSelector) -> None:
    for name in ("batch_id", "manifest_version"):
        value = getattr(selector, name)
        if (
            not isinstance(value, str)
            or not value.strip()
            or "/" in value
            or ".." in value
        ):
            raise SnapshotError(
                "SCOPE_INVALID", "SNAPSHOT", f"{name} is missing or invalid"
            )


def _validate_uri(uri: object, expected_filename: str) -> None:
    if not isinstance(uri, str) or ".." in uri or "?" in uri or "#" in uri:
        raise _invalid("URI_OUT_OF_SCOPE", "Manifest URI is not a fixed Volume path")
    if not uri.startswith(_VOLUME_PREFIX):
        raise _invalid(
            "URI_OUT_OF_SCOPE", "Manifest URI is outside the approved retrieval Volume"
        )
    filename = uri[len(_VOLUME_PREFIX) :]
    if "/" in filename or filename.startswith("fixtures/"):
        raise _invalid(
            "URI_OUT_OF_SCOPE",
            "Manifest URI points outside the approved corpus directory",
        )
    if filename != expected_filename:
        raise _invalid(
            "URI_MISMATCH",
            "Manifest URI does not match the row's content-addressed filename",
        )


def _fingerprint(
    selector: SnapshotSelector,
    rows: Sequence[dict[str, object]],
) -> str:
    def order(row: Mapping[str, object]) -> tuple[object, ...]:
        return (row["document_id"], row["document_version"], row["source_version"])

    signed = {
        "batch_id": selector.batch_id,
        "manifest_version": selector.manifest_version,
        "rows": [
            {name: row[name] for name in _FINGERPRINT_FIELDS}
            for row in sorted(rows, key=order)
        ],
    }
    return sha256(canonical_json(signed).encode("utf-8")).hexdigest()


def read_snapshot(
    selector: SnapshotSelector,
    rows: Sequence[Mapping[str, object]],
    read_bytes: Callable[[str], bytes],
    *,
    expected_snapshot_sha256: str | None = None,
) -> VerifiedSnapshot:
    """Verify the whole allowlist before returning any document bytes.

    Selector, kind, URI, duplicate-key and fingerprint failures stop the
    snapshot before the first read. A byte/hash/UTF-8 failure excludes only
    that row and is reported as ``PARTIAL`` when other rows remain verified.
    """
    _validate_selector(selector)
    if not rows:
        raise _invalid(
            "SNAPSHOT_EMPTY", "The selected batch and manifest version have no rows"
        )
    if expected_snapshot_sha256 is not None and (
        not isinstance(expected_snapshot_sha256, str)
        or _HEX_SHA256.fullmatch(expected_snapshot_sha256.lower()) is None
    ):
        raise SnapshotError(
            "SCOPE_INVALID", "SNAPSHOT", "Expected snapshot fingerprint is invalid"
        )

    prepared: list[dict[str, object]] = []
    seen_keys: set[tuple[object, ...]] = set()
    for values in rows:
        canonical = _canonical_row(values)
        if (
            canonical["source_batch_id"] != selector.batch_id
            or canonical["manifest_version"] != selector.manifest_version
        ):
            raise _invalid(
                "SNAPSHOT_REVISION_MISMATCH",
                "A manifest row belongs to another batch or revision",
            )
        key = tuple(canonical[name] for name in GOLD_MANIFEST_SPEC.business_key)
        if key in seen_keys:
            raise _invalid(
                "SNAPSHOT_DUPLICATE_KEY",
                "The selected snapshot has a duplicate business key",
            )
        seen_keys.add(key)
        if canonical["document_kind"] not in RETRIEVAL_DOCUMENT_KINDS:
            raise _invalid(
                "SNAPSHOT_KIND_NOT_ALLOWED",
                "A manifest row has a disallowed document kind",
            )
        prepared.append(canonical)

    fingerprint = _fingerprint(selector, prepared)
    if (
        expected_snapshot_sha256 is not None
        and fingerprint != expected_snapshot_sha256.lower()
    ):
        raise _invalid(
            "SNAPSHOT_DRIFT",
            "The selected snapshot fingerprint differs from the expected value",
        )

    hashes_by_revision: dict[tuple[object, ...], set[object]] = defaultdict(set)
    for row in prepared:
        revision = (row["document_id"], row["document_version"])
        hashes_by_revision[revision].add(row["content_sha256"])
    conflict_ids = {
        row_id for (row_id, _), hashes in hashes_by_revision.items() if len(hashes) > 1
    }

    unverified = [
        UnverifiedDocument(
            str(row["document_id"]),
            int(row["document_version"]),
            "REVISION",
            "REVISION_CONFLICT",
        )
        for row in prepared
        if row["document_id"] in conflict_ids
    ]
    revision_groups: dict[tuple[object, ...], list[dict[str, object]]] = defaultdict(
        list
    )
    for row in prepared:
        if row["document_id"] in conflict_ids:
            continue
        revision = (
            row["document_id"],
            row["document_version"],
            row["manifest_version"],
            row["content_sha256"],
        )
        revision_groups[revision].append(row)
    representatives = [
        max(group, key=lambda item: item["source_version"])
        for group in revision_groups.values()
    ]
    merged_replays = sum(len(group) - 1 for group in revision_groups.values())

    documents: list[VerifiedDocument] = []
    for row in sorted(
        representatives,
        key=lambda item: (
            item["document_id"],
            item["document_version"],
            item["source_version"],
        ),
    ):
        document_id = str(row["document_id"])
        document_version = int(row["document_version"])

        expected_filename = f"{document_id}-v{document_version}-s{row['source_version']}-{row['content_sha256']}.md"
        uri = row["uri"]
        _validate_uri(uri, expected_filename)

        try:
            content = read_bytes(str(uri))
        except Exception as read_error:  # noqa: BLE001 - storage errors may quote bytes
            # Deliberately discard the exception text: a storage error may quote bytes.
            del read_error
            unverified.append(
                UnverifiedDocument(
                    document_id, document_version, "READ", "DOCUMENT_UNVERIFIED"
                )
            )
            continue
        if not isinstance(content, bytes):
            unverified.append(
                UnverifiedDocument(
                    document_id, document_version, "READ", "DOCUMENT_UNVERIFIED"
                )
            )
            continue
        if sha256(content).hexdigest() != row["content_sha256"]:
            unverified.append(
                UnverifiedDocument(
                    document_id, document_version, "HASH", "DOCUMENT_UNVERIFIED"
                )
            )
            continue
        try:
            content.decode("utf-8")
        except UnicodeDecodeError:
            unverified.append(
                UnverifiedDocument(
                    document_id, document_version, "DECODE", "DOCUMENT_UNVERIFIED"
                )
            )
            continue
        if len(content) > MAX_CORPUS_DOCUMENT_BYTES:
            unverified.append(
                UnverifiedDocument(
                    document_id, document_version, "SIZE", "DOCUMENT_UNVERIFIED"
                )
            )
            continue
        documents.append(
            VerifiedDocument(row, str(uri), content, str(row["content_sha256"]))
        )

    if not documents:
        if any(item.reason_code == "REVISION_CONFLICT" for item in unverified):
            raise _invalid(
                "REVISION_CONFLICT",
                "Every document in the snapshot has a conflicting revision",
            )
        raise SnapshotError(
            "DOCUMENT_UNVERIFIED",
            "DOCUMENT",
            "No document in the snapshot could be verified",
        )

    return VerifiedSnapshot(
        selector=selector,
        status="PARTIAL" if unverified else "VERIFIED",
        snapshot_sha256=fingerprint,
        documents=tuple(documents),
        unverified=tuple(unverified),
        merged_replays=merged_replays,
    )


def snapshot_summary(snapshot: VerifiedSnapshot) -> dict[str, object]:
    """Return a shareable, body-free description of a verified snapshot."""
    return {
        "batch_id": snapshot.selector.batch_id,
        "manifest_version": snapshot.selector.manifest_version,
        "snapshot_sha256": snapshot.snapshot_sha256,
        "status": snapshot.status,
        "verified_count": len(snapshot.documents),
        "unverified_count": len(snapshot.unverified),
        "merged_replays": snapshot.merged_replays,
        "documents": [
            {
                "document_key": list(document.document_key),
                "content_sha256": document.content_sha256,
            }
            for document in snapshot.documents
        ],
        "unverified": [
            {
                "document_id": item.document_id,
                "document_version": item.document_version,
                "stage": item.stage,
                "reason_code": item.reason_code,
            }
            for item in snapshot.unverified
        ],
    }
