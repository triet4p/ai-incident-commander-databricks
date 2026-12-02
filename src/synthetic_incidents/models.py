"""Immutable values returned by the synthetic fixture generator."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from .config import GeneratorConfig


@dataclass(frozen=True)
class SourceRecord:
    """One raw source payload and its scenario-time availability."""

    source_name: str
    source_record_id: str
    source_version: int
    source_available_at_utc: datetime
    payload_json: str
    payload_sha256: str

    @property
    def payload(self) -> dict[str, object]:
        """Return a decoded copy of the canonical raw payload."""
        return cast(dict[str, object], json.loads(self.payload_json))


@dataclass(frozen=True)
class SyntheticDataset:
    """Generated records, batch identity, and execution-metadata-free hash."""

    config: GeneratorConfig
    batch_id: str
    records: tuple[SourceRecord, ...]
    logical_sha256: str

    @property
    def documents(self) -> tuple[SourceRecord, ...]:
        """Return source records that carry runbooks or historical documents."""
        return tuple(record for record in self.records if record.source_name == "document_version")
