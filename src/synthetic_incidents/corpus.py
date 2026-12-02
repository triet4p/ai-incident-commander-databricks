"""Plan and safely publish versioned, retrieval-allowlisted documents."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from hashlib import sha256

from .bronze import TableMetadata
from .corpus_contracts import (
    BRONZE_SCHEMA,
    CORPUS_VOLUME_NAME,
    PROJECT_CATALOG,
    CORPUS_DOCUMENT_TABLE,
    CORPUS_VOLUME_URI,
    GOLD_MANIFEST_SPEC,
    MAX_CORPUS_DOCUMENT_BYTES,
    MAX_CORPUS_DOCUMENTS,
    RETRIEVAL_DOCUMENT_KINDS,
    CorpusDocument,
    CorpusInspection,
    CorpusManifestRow,
    CorpusPlan,
    CorpusPublishResult,
    CorpusStore,
    CORPUS_VOLUME_COMMENT,
    CorpusVolumeMetadata,
)
from .silver_contracts import SILVER_TABLES_BY_NAME, SilverRow


class CorpusError(RuntimeError):
    """Base error raised when the retrieval corpus cannot be published safely."""


class CorpusWorkspaceError(CorpusError):
    """A Databricks Volume or SQL operation is unavailable or failed safely."""


class CorpusGuardError(CorpusError):
    """A corpus source, target, identity, or allowlist check failed."""


class CorpusConflictError(CorpusError):
    """Existing corpus content or manifest data conflicts with the planned version."""


_HEX_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_SAFE_COMPONENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_SAFE_DOCUMENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_DOCUMENT_SPEC = SILVER_TABLES_BY_NAME[CORPUS_DOCUMENT_TABLE]
_DOCUMENT_COLUMNS = frozenset(column.name for column in _DOCUMENT_SPEC.columns)


def _required_string(values: Mapping[str, object], name: str) -> str:
    value = values.get(name)
    if not isinstance(value, str) or not value.strip():
        raise CorpusGuardError(f"Silver document field {name} is missing or invalid")
    return value


def _positive_integer(values: Mapping[str, object], name: str) -> int:
    value = values.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise CorpusGuardError(f"Silver document field {name} is not a positive integer")
    return value


def _sha256_field(values: Mapping[str, object], name: str) -> str:
    value = _required_string(values, name)
    if _HEX_SHA256.fullmatch(value) is None:
        raise CorpusGuardError(f"Silver document field {name} is not a SHA-256 digest")
    return value


def _utc_datetime(values: Mapping[str, object], name: str, *, nullable: bool = False) -> datetime | None:
    value = values.get(name)
    if value is None and nullable:
        return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise CorpusGuardError(f"Silver document field {name} is not an offset-aware timestamp")
    return value.astimezone(UTC)


def _safe_component(value: str, label: str) -> str:
    if _SAFE_COMPONENT.fullmatch(value) is None:
        raise CorpusGuardError(f"{label} must use letters, digits, dot, underscore, or hyphen")
    return value


def build_corpus_plan(
    batch_id: str,
    manifest_version: str,
    source_rows: Sequence[SilverRow],
) -> CorpusPlan:
    """Build one versioned manifest from Silver document rows, never from a directory scan."""
    _safe_component(batch_id, "batch_id")
    _safe_component(manifest_version, "manifest_version")
    if not source_rows:
        raise CorpusError("The selected Silver batch contains no allowlisted document versions")
    if len(source_rows) > MAX_CORPUS_DOCUMENTS:
        raise CorpusGuardError("The selected batch exceeds the corpus document limit")

    documents: list[CorpusDocument] = []
    keys: set[tuple[object, ...]] = set()
    for source in source_rows:
        if source.table_name != CORPUS_DOCUMENT_TABLE:
            raise CorpusGuardError("Corpus publication accepts only Silver document_version rows")
        values = source.values
        if set(values) != _DOCUMENT_COLUMNS:
            raise CorpusGuardError("Silver document row contains fields outside its fixed contract")
        kind = _required_string(values, "document_kind")
        if kind not in RETRIEVAL_DOCUMENT_KINDS:
            raise CorpusGuardError("Document kind is outside the positive retrieval allowlist")

        document_id = _required_string(values, "document_id")
        if _SAFE_DOCUMENT_ID.fullmatch(document_id) is None:
            raise CorpusGuardError("Document ID is not safe for a fixed-volume filename")
        document_version = _positive_integer(values, "document_version")
        source_version = _positive_integer(values, "source_version")
        source_record_id = _required_string(values, "source_record_id")
        source_batch_id = _required_string(values, "source_batch_id")
        source_name = _required_string(values, "source_name")
        if source_name != CORPUS_DOCUMENT_TABLE:
            raise CorpusGuardError("Corpus lineage must point to Silver document_version")
        body_text = _required_string(values, "body_text")
        content = body_text.encode("utf-8")
        if len(content) > MAX_CORPUS_DOCUMENT_BYTES:
            raise CorpusGuardError("A corpus document exceeds the supported content size")
        content_sha256 = sha256(content).hexdigest()
        if content_sha256 != _sha256_field(values, "body_sha256"):
            raise CorpusGuardError("Silver body_sha256 does not match the UTF-8 document content")

        _required_string(values, "title")
        topic = _required_string(values, "topic")
        service_id = values.get("service_id")
        if service_id is not None and (not isinstance(service_id, str) or not service_id.strip()):
            raise CorpusGuardError("Silver document service_id is invalid")
        valid_from = _utc_datetime(values, "valid_from_utc")
        valid_to = _utc_datetime(values, "valid_to_utc", nullable=True)
        source_available = _utc_datetime(values, "source_available_at_utc")
        ingested_at = _utc_datetime(values, "ingested_at_utc")
        published_at = _utc_datetime(values, "published_at_utc")
        if valid_from is None or source_available is None or ingested_at is None or published_at is None:
            raise CorpusGuardError("Silver document timestamps are incomplete")
        if valid_to is not None and valid_to <= valid_from:
            raise CorpusGuardError("Silver document validity interval is not increasing")
        if published_at > source_available:
            raise CorpusGuardError("Document availability precedes its published timestamp")

        source_version_hash = _sha256_field(values, "payload_sha256")
        _sha256_field(values, "business_sha256")
        contract_version = _required_string(values, "contract_version")
        generator_version = _required_string(values, "generator_version")
        seed = values.get("seed")
        if not isinstance(seed, int) or isinstance(seed, bool):
            raise CorpusGuardError("Silver document seed is not an integer")

        filename = (
            f"{document_id}-v{document_version}-s{source_version}-{content_sha256}.md"
        )
        uri = f"{CORPUS_VOLUME_URI}/{filename}"
        manifest_values: dict[str, object] = {
            "document_id": document_id,
            "document_version": document_version,
            "manifest_version": manifest_version,
            "source_version": source_version,
            "document_kind": kind,
            "service_id": service_id,
            "topic": topic,
            "valid_from_utc": valid_from,
            "valid_to_utc": valid_to,
            "content_sha256": content_sha256,
            "source_name": source_name,
            "source_record_id": source_record_id,
            "source_batch_id": source_batch_id,
            "payload_sha256": source_version_hash,
            "source_available_at_utc": source_available,
            "contract_version": contract_version,
            "generator_version": generator_version,
            "seed": seed,
            "ingested_at_utc": ingested_at,
            "uri": uri,
        }
        row = CorpusManifestRow(manifest_values)
        if row.key in keys:
            raise CorpusConflictError("The selected Silver batch has duplicate document versions")
        keys.add(row.key)
        documents.append(CorpusDocument(row, uri, content, content_sha256))

        # Title is deliberately not published: the manifest contract has no title field.

    documents.sort(key=lambda document: document.manifest_row.key)
    return CorpusPlan(batch_id, manifest_version, tuple(documents))


def validate_corpus_inspection(inspection: CorpusInspection) -> None:
    """Reject an unowned Volume or manifest table before any workspace write."""
    if not inspection.current_user.strip():
        raise CorpusGuardError("The active Databricks SQL identity could not be determined")
    if inspection.volume is not None:
        _validate_volume(inspection.volume, inspection.current_user)
    if inspection.manifest_table is not None:
        _validate_manifest_table(inspection.manifest_table, inspection.current_user)


def _validate_volume(volume: CorpusVolumeMetadata, current_user: str) -> None:
    if (
        volume.catalog != PROJECT_CATALOG
        or volume.schema != BRONZE_SCHEMA
        or volume.name != CORPUS_VOLUME_NAME
    ):
        raise CorpusGuardError("Corpus writes are restricted to the fixed Bronze Volume")
    if volume.volume_type.upper() != "MANAGED":
        raise CorpusGuardError("The corpus Volume must be a managed Unity Catalog Volume")
    if volume.owner.casefold() != current_user.casefold():
        raise CorpusGuardError("The corpus Volume is not owned by the active Databricks identity")
    if volume.comment != CORPUS_VOLUME_COMMENT:
        raise CorpusGuardError("The corpus Volume lacks the expected project ownership marker")


def _validate_manifest_table(table: TableMetadata, current_user: str) -> None:
    if table.name != GOLD_MANIFEST_SPEC.name:
        raise CorpusGuardError("Gold inventory returned an unexpected corpus target")
    if table.table_type.upper() != "MANAGED" or (table.data_source_format or "").upper() != "DELTA":
        raise CorpusGuardError("The Gold corpus manifest must be a managed Delta table")
    if (table.owner or "").casefold() != current_user.casefold():
        raise CorpusGuardError("The Gold corpus manifest is not owned by the active identity")
    if table.comment != GOLD_MANIFEST_SPEC.owner_comment:
        raise CorpusGuardError("The Gold corpus manifest lacks its project ownership marker")
    expected = tuple(
        (column.data_type, column.name, column.nullable)
        for column in GOLD_MANIFEST_SPEC.columns
    )
    actual = tuple(
        (
            "BIGINT" if column.data_type.upper() == "LONG" else column.data_type.upper(),
            column.name,
            column.nullable,
        )
        for column in table.columns
    )
    if actual != expected:
        raise CorpusGuardError("Gold retrieval_document_manifest does not match its contract schema")


class CorpusPublisher:
    """Publish immutable source files and their positive Gold retrieval allowlist."""

    def __init__(self, store: CorpusStore) -> None:
        self._store = store

    def publish(self, batch_id: str, manifest_version: str) -> CorpusPublishResult:
        inspection = self._store.inspect()
        validate_corpus_inspection(inspection)
        source_rows = self._store.load_documents(batch_id)
        plan = build_corpus_plan(batch_id, manifest_version, source_rows)
        self._store.preflight_manifest(plan, inspection)
        volume = self._store.ensure_volume(inspection)
        _validate_volume(volume, inspection.current_user)

        for document in plan.documents:
            self._store.write_document(document.uri, document.content)
            actual_content = self._store.read_document(document.uri)
            if sha256(actual_content).hexdigest() != document.content_sha256:
                raise CorpusConflictError("Volume file read-back does not match the Silver content hash")

        self._store.create_manifest_if_missing(inspection)
        self._store.merge_manifest(plan)
        self._store.verify_manifest(plan)
        return CorpusPublishResult(
            batch_id=plan.batch_id,
            manifest_version=plan.manifest_version,
            document_count=len(plan.documents),
            volume_uri=CORPUS_VOLUME_URI,
        )
