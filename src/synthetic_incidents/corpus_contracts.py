"""Fixed corpus storage targets, allowlist manifest schema, and typed values."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from .bronze import TableMetadata
from .gold_contracts import GoldColumn, GoldTableSpec
from .silver_contracts import SilverRow

PROJECT_CATALOG = "ai_incident_commander"
BRONZE_SCHEMA = "bronze_layer"
GOLD_SCHEMA = "gold_layer"
CORPUS_VOLUME_NAME = "incident_corpus"
CORPUS_VOLUME_COMMENT = "ai-incident-commander-managed-retrieval-corpus-v1"
CORPUS_VOLUME_URI = f"/Volumes/{PROJECT_CATALOG}/{BRONZE_SCHEMA}/{CORPUS_VOLUME_NAME}"
CORPUS_VOLUME_DBFS_URI = f"dbfs:{CORPUS_VOLUME_URI}"
CORPUS_DOCUMENT_TABLE = "document_version"
RETRIEVAL_MANIFEST_TABLE = "retrieval_document_manifest"
RETRIEVAL_MANIFEST_COMMENT = "ai-incident-commander-retrieval-document-manifest-v1"
RETRIEVAL_DOCUMENT_KINDS = frozenset({"RUNBOOK", "POSTMORTEM"})
MAX_CORPUS_DOCUMENTS = 1000
MAX_CORPUS_DOCUMENT_BYTES = 1_048_576

GOLD_MANIFEST_SPEC = GoldTableSpec(
    name=RETRIEVAL_MANIFEST_TABLE,
    owner_comment=RETRIEVAL_MANIFEST_COMMENT,
    columns=(
        GoldColumn("document_id", "STRING"),
        GoldColumn("document_version", "INT"),
        GoldColumn("manifest_version", "STRING"),
        GoldColumn("source_version", "INT"),
        GoldColumn("document_kind", "STRING"),
        GoldColumn("service_id", "STRING", True),
        GoldColumn("topic", "STRING"),
        GoldColumn("valid_from_utc", "TIMESTAMP"),
        GoldColumn("valid_to_utc", "TIMESTAMP", True),
        GoldColumn("content_sha256", "STRING"),
        GoldColumn("source_name", "STRING"),
        GoldColumn("source_record_id", "STRING"),
        GoldColumn("source_batch_id", "STRING"),
        GoldColumn("payload_sha256", "STRING"),
        GoldColumn("source_available_at_utc", "TIMESTAMP"),
        GoldColumn("contract_version", "STRING"),
        GoldColumn("generator_version", "STRING"),
        GoldColumn("seed", "BIGINT"),
        GoldColumn("ingested_at_utc", "TIMESTAMP"),
        GoldColumn("uri", "STRING"),
    ),
    business_key=("document_id", "document_version", "manifest_version", "source_version"),
)


@dataclass(frozen=True)
class CorpusVolumeMetadata:
    catalog: str
    schema: str
    name: str
    volume_type: str
    owner: str
    comment: str | None


@dataclass(frozen=True)
class CorpusInspection:
    current_user: str
    volume: CorpusVolumeMetadata | None
    manifest_table: TableMetadata | None


@dataclass(frozen=True)
class CorpusManifestRow:
    values: Mapping[str, object]

    @property
    def key(self) -> tuple[object, ...]:
        return tuple(self.values[name] for name in GOLD_MANIFEST_SPEC.business_key)


@dataclass(frozen=True)
class CorpusDocument:
    manifest_row: CorpusManifestRow
    uri: str
    content: bytes
    content_sha256: str


@dataclass(frozen=True)
class CorpusPlan:
    batch_id: str
    manifest_version: str
    documents: tuple[CorpusDocument, ...]

    @property
    def manifest_rows(self) -> tuple[CorpusManifestRow, ...]:
        return tuple(document.manifest_row for document in self.documents)


@dataclass(frozen=True)
class CorpusPublishResult:
    batch_id: str
    manifest_version: str
    document_count: int
    volume_uri: str


class CorpusStore(Protocol):
    """Workspace operations required to publish an allowlisted corpus batch."""

    def inspect(self) -> CorpusInspection: ...

    def load_documents(self, batch_id: str) -> tuple[SilverRow, ...]: ...

    def preflight_manifest(self, plan: CorpusPlan, inspection: CorpusInspection) -> None: ...

    def ensure_volume(self, inspection: CorpusInspection) -> CorpusVolumeMetadata: ...

    def write_document(self, uri: str, content: bytes) -> None: ...

    def read_document(self, uri: str) -> bytes: ...

    def create_manifest_if_missing(self, inspection: CorpusInspection) -> None: ...

    def merge_manifest(self, plan: CorpusPlan) -> None: ...

    def verify_manifest(self, plan: CorpusPlan) -> None: ...
