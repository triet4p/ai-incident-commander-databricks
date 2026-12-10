"""Immutable values returned by the synthetic fixture generator."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from typing import cast

from .config import GENERATOR_VERSION, GeneratorConfig
from .serialization import canonical_json, format_utc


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

def synthetic_record_id(
    config: GeneratorConfig,
    namespace: str,
    logical_key: str,
    *,
    seed_sensitive: bool = True,
    config_sensitive: bool = True,
) -> str:
    """Derive a deterministic record ID from seed, config, and a logical key.

    Shared by the walkthrough generator and the fleet telemetry builder so
    both derive identical identities for the same logical key.
    """
    identity: dict[str, object] = {
        "generator_version": GENERATOR_VERSION,
        "namespace": namespace,
        "logical_key": logical_key,
    }
    if seed_sensitive:
        identity["seed"] = config.seed
    if config_sensitive:
        identity["config_sha256"] = config.config_sha256
    digest = sha256(canonical_json(identity).encode("utf-8")).hexdigest()[:24]
    return f"{namespace}-{digest}"


def make_source_record(
    source_name: str,
    source_record_id: str,
    available_at: datetime,
    payload: dict[str, object],
    *,
    source_version: int = 1,
) -> SourceRecord:
    """Build one raw source record, stamping availability into the payload."""
    raw_payload = dict(payload)
    raw_payload["source_available_at_utc"] = format_utc(available_at)
    payload_json = canonical_json(raw_payload)
    return SourceRecord(
        source_name=source_name,
        source_record_id=source_record_id,
        source_version=source_version,
        source_available_at_utc=available_at,
        payload_json=payload_json,
        payload_sha256=sha256(payload_json.encode("utf-8")).hexdigest(),
    )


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
