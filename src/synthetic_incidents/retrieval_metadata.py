"""Project retrieval-support metadata from one verified snapshot onto chunks.

The projection is deliberately a separate pass: chunk ids, spans, eligibility
and score are produced by the earlier steps and are never recomputed here. It
copies only manifest fields that serve search, scope filtering or source
tracing, so evaluator labels, document text and operational lineage fields
cannot enter a hit through metadata. Records are keyed by stable unit id and by
content revision, which keeps two revisions of the same document separate even
when they share a document id.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from types import MappingProxyType

from .retrieval_baseline import document_fields
from .retrieval_chunking import Chunk, ChunkIndex
from .retrieval_snapshot import VerifiedDocument, VerifiedSnapshot
from .serialization import canonical_json

METADATA_CONTRACT_VERSION = "retrieval-metadata-v1"
SERVICE_ASSIGNED = "ASSIGNED"
SERVICE_UNASSIGNED = "UNASSIGNED"
RANK_EFFECT = "NONE"

# Positive allowlist: a future field is excluded until someone proves it is
# needed for search, a declared filter or tracing the source of a hit. In
# particular there is no body, no expected evidence and no ingested_at_utc.
PROJECTED_FIELDS = frozenset(
    {
        "document_id",
        "document_version",
        "manifest_version",
        "source_version",
        "document_kind",
        "service_id",
        "service_binding",
        "topic",
        "valid_from_utc",
        "valid_to_utc",
        "source_available_at_utc",
        "content_sha256",
        "source_name",
        "source_record_id",
        "source_batch_id",
        "payload_sha256",
        "uri",
        "snapshot_sha256",
        "metadata_contract_version",
        "unit_kind",
        "unit_id",
        "unit_config_sha256",
        "byte_start",
        "byte_end",
        "line_start",
        "line_end",
        "section_path",
        "chunk_text_sha256",
    }
)


class MetadataError(RuntimeError):
    """A projection guard failed; the message never contains document text."""

    def __init__(self, reason_code: str, stage: str, message: str) -> None:
        self.reason_code = reason_code
        self.stage = stage
        super().__init__(message)


@dataclass(frozen=True)
class ChunkMetadata:
    """One chunk's body-free manifest projection and stable identity keys."""

    unit_id: str
    document_key: tuple[object, ...]
    revision_key: tuple[object, ...]
    fields: Mapping[str, object]


@dataclass(frozen=True)
class MetadataIndex:
    """Projections for one verified snapshot and one chunk configuration."""

    unit_config_sha256: str
    snapshot_sha256: str
    metadata_sha256: str
    by_unit_id: Mapping[str, ChunkMetadata]
    by_revision: Mapping[tuple[object, ...], tuple[ChunkMetadata, ...]]


def _unit_fields(chunk: Chunk, unit_config_sha256: str) -> dict[str, object]:
    """Mirror the chunk hit's unit shape so attaching metadata cannot alter it."""
    return {
        "unit_kind": "CHUNK",
        "unit_id": chunk.unit_id,
        "unit_config_sha256": unit_config_sha256,
        "byte_start": chunk.byte_start,
        "byte_end": chunk.byte_end,
        "line_start": chunk.line_start,
        "line_end": chunk.line_end,
        "section_path": None
        if chunk.section_path is None
        else list(chunk.section_path),
        "chunk_text_sha256": chunk.text_sha256,
    }


def _project_fields(
    document: VerifiedDocument,
    chunk: Chunk,
    *,
    snapshot_sha256: str,
    unit_config_sha256: str,
) -> Mapping[str, object]:
    """Copy allowlisted manifest fields plus the already verified unit span."""
    fields = document_fields(document)
    service_id = fields["service_id"]
    # A NULL service means "not bound to a service", never an empty service
    # name and never a reason to widen the query scope.
    fields["service_binding"] = (
        SERVICE_UNASSIGNED if service_id is None else SERVICE_ASSIGNED
    )
    fields.update(_unit_fields(chunk, unit_config_sha256))
    fields["snapshot_sha256"] = snapshot_sha256
    fields["metadata_contract_version"] = METADATA_CONTRACT_VERSION
    if set(fields) != PROJECTED_FIELDS:
        raise MetadataError(
            "METADATA_FIELDS_FOREIGN",
            "METADATA",
            "A projected field is outside the retrieval allowlist",
        )
    return MappingProxyType(fields)


def _fingerprint(metadata: Mapping[str, ChunkMetadata], unit_config_sha256: str) -> str:
    records = [
        {
            "unit_id": record.unit_id,
            "document_key": list(record.document_key),
            "revision_key": list(record.revision_key),
            "fields": dict(record.fields),
        }
        for record in sorted(metadata.values(), key=lambda item: item.unit_id)
    ]
    signed = {"records": records, "unit_config_sha256": unit_config_sha256}
    return sha256(canonical_json(signed).encode("utf-8")).hexdigest()


def build_metadata_index(
    snapshot: VerifiedSnapshot, index: ChunkIndex
) -> MetadataIndex:
    """Project verified manifest metadata once per chunk of the given index.

    A missing chunk set or a repeated unit id means the index is not the one
    built from this snapshot. Stop instead of borrowing metadata from another
    revision: the projection must never mix lineages under one unit id.
    """
    if not isinstance(snapshot, VerifiedSnapshot):
        raise MetadataError(
            "SCOPE_INVALID", "METADATA", "A verified snapshot is required"
        )
    if not isinstance(index, ChunkIndex):
        raise MetadataError("SCOPE_INVALID", "METADATA", "A chunk index is required")

    by_unit_id: dict[str, ChunkMetadata] = {}
    grouped: dict[tuple[object, ...], list[ChunkMetadata]] = defaultdict(list)
    for document in snapshot.documents:
        chunks = index.by_revision.get(document.revision_key)
        if not chunks:
            raise MetadataError(
                "METADATA_INDEX_MISMATCH",
                "METADATA",
                "The chunk index does not cover a verified document revision",
            )
        for chunk in chunks:
            if chunk.unit_id in by_unit_id:
                raise MetadataError(
                    "METADATA_LINEAGE_CONFLICT",
                    "METADATA",
                    "A chunk id would receive metadata from two lineages",
                )
            record = ChunkMetadata(
                unit_id=chunk.unit_id,
                document_key=document.document_key,
                revision_key=document.revision_key,
                fields=_project_fields(
                    document,
                    chunk,
                    snapshot_sha256=snapshot.snapshot_sha256,
                    unit_config_sha256=index.unit_config_sha256,
                ),
            )
            by_unit_id[chunk.unit_id] = record
            grouped[document.revision_key].append(record)

    return MetadataIndex(
        unit_config_sha256=index.unit_config_sha256,
        snapshot_sha256=snapshot.snapshot_sha256,
        metadata_sha256=_fingerprint(by_unit_id, index.unit_config_sha256),
        by_unit_id=MappingProxyType(by_unit_id),
        by_revision=MappingProxyType(
            {key: tuple(records) for key, records in grouped.items()}
        ),
    )


def attach_chunk_metadata(
    envelope: Mapping[str, object], metadata: MetadataIndex
) -> dict[str, object]:
    """Add a body-free projection to each chunk hit without reordering hits.

    Rank, score and unit stay exactly as the chunk search produced them: the
    projection is descriptive data, not a filter, score or second ranking pass.
    """
    if not isinstance(metadata, MetadataIndex):
        raise MetadataError("SCOPE_INVALID", "METADATA", "A metadata index is required")
    hits = envelope.get("hits")
    if not isinstance(hits, Sequence) or isinstance(hits, (str, bytes)):
        raise MetadataError("METADATA_INDEX_MISMATCH", "METADATA", "No hits to project")

    attached: list[dict[str, object]] = []
    for hit in hits:
        if not isinstance(hit, Mapping):
            raise MetadataError("METADATA_INDEX_MISMATCH", "METADATA", "Invalid hit")
        unit = hit.get("unit")
        document = hit.get("document")
        if not isinstance(unit, Mapping) or not isinstance(document, Mapping):
            raise MetadataError("METADATA_INDEX_MISMATCH", "METADATA", "Invalid hit")
        record = metadata.by_unit_id.get(str(unit.get("unit_id")))
        if (
            record is None
            or record.fields["unit_config_sha256"] != unit["unit_config_sha256"]
            or record.fields["content_sha256"] != document["content_sha256"]
            or record.fields["document_version"] != document["document_version"]
            or record.fields["source_version"] != document["source_version"]
        ):
            raise MetadataError(
                "METADATA_INDEX_MISMATCH",
                "METADATA",
                "A hit does not match the projected chunk lineage",
            )
        projected = dict(hit)
        projected["metadata"] = dict(record.fields)
        attached.append(projected)

    result = dict(envelope)
    result["hits"] = attached
    result["metadata_projection"] = {
        "metadata_contract_version": METADATA_CONTRACT_VERSION,
        "metadata_sha256": metadata.metadata_sha256,
        "unit_config_sha256": metadata.unit_config_sha256,
        "snapshot_sha256": metadata.snapshot_sha256,
        "rank_effect": RANK_EFFECT,
        "service_binding_values": [SERVICE_ASSIGNED, SERVICE_UNASSIGNED],
    }
    return result


def metadata_inventory(metadata: MetadataIndex) -> list[dict[str, object]]:
    """Body-free projection inventory ordered by document identity and span."""

    def order(record: ChunkMetadata) -> tuple[object, ...]:
        fields = record.fields
        return (
            str(fields["document_id"]),
            int(fields["document_version"]),
            int(fields["source_version"]),
            int(fields["byte_start"]),
            str(fields["unit_id"]),
        )

    return [
        {
            "document_key": list(record.document_key),
            "revision_key": list(record.revision_key),
            "fields": dict(record.fields),
        }
        for record in sorted(metadata.by_unit_id.values(), key=order)
    ]


def metadata_error_summary(error: MetadataError) -> dict[str, object]:
    """A body-free error envelope for a stopped notebook cell."""
    return {
        "status": "ERROR",
        "reason_codes": [error.reason_code],
        "stage": error.stage,
        "hits": [],
    }
