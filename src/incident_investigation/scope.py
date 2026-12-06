"""Frozen investigation scope used by every read-only evidence tool.

The scope is built once by the runtime from approved configuration.  User text,
tool results and evidence bodies never reach this module: they cannot widen a
service list, move a cutoff or replace a snapshot.  The field set and the hash
formula are those of the investigation contract, so the same scope has the same
identity in every envelope and in every later context strategy.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from synthetic_incidents.serialization import canonical_json, format_utc

SCOPE_POLICY_VERSION = "investigation-scope-v1"
VALIDITY_POLICIES = ("CURRENT_AT_AS_OF", "INCLUDE_HISTORICAL")


def require_utc(value: object, label: str) -> datetime:
    """Reject non-timestamps and naive values instead of guessing a timezone."""
    if not isinstance(value, datetime):
        raise TypeError(f"{label} must be a timestamp")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must include a UTC offset")
    return value.astimezone(UTC)


class RetrievalEngine(BaseModel):
    """Identity of the approved retrieval engine (never a live endpoint guess)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_name: str = Field(alias="schema", min_length=1)
    kind: str = Field(min_length=1)
    id: str = Field(min_length=1)
    config_sha256: str = Field(min_length=1)

    def mapping(self) -> dict[str, str]:
        """Render the four contract fields with their wire names."""
        return {
            "config_sha256": self.config_sha256,
            "id": self.id,
            "kind": self.kind,
            "schema": self.schema_name,
        }


class InvestigationScope(BaseModel):
    """Immutable investigation identity; not a request from the model."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    scope_policy_version: Literal["investigation-scope-v1"] = SCOPE_POLICY_VERSION
    investigation_id: str = Field(min_length=1)
    incident_id: str = Field(min_length=1)
    environment_id: str = Field(min_length=1)
    affected_service_id: str = Field(min_length=1)
    service_scope: tuple[str, ...]
    window_start_utc: datetime
    window_end_utc: datetime
    diagnostic_cutoff_utc: datetime
    batch_id: str = Field(min_length=1)
    manifest_version: str = Field(min_length=1)
    retrieval_snapshot_sha256: str = Field(min_length=1)
    retrieval_engine: RetrievalEngine
    unit_config_sha256: str = Field(min_length=1)
    ranking_config_sha256: str = Field(min_length=1)
    validity_policy: Literal["CURRENT_AT_AS_OF", "INCLUDE_HISTORICAL"] = (
        "CURRENT_AT_AS_OF"
    )
    native_retrieval: bool = False

    @field_validator("service_scope")
    @classmethod
    def _service_scope_is_nonempty_and_unique(
        cls, value: tuple[str, ...]
    ) -> tuple[str, ...]:
        if not value or any(not item.strip() for item in value):
            raise ValueError("service_scope must contain at least one named service")
        if len(set(value)) != len(value):
            raise ValueError("service_scope must not repeat a service")
        return value

    @field_validator("window_start_utc", "window_end_utc", "diagnostic_cutoff_utc")
    @classmethod
    def _timestamps_are_aware(cls, value: datetime) -> datetime:
        return require_utc(value, "scope timestamp")

    @model_validator(mode="after")
    def _scope_is_coherent(self) -> InvestigationScope:
        if self.window_start_utc >= self.window_end_utc:
            raise ValueError("window_start_utc must be strictly before window_end_utc")
        if self.affected_service_id not in self.service_scope:
            raise ValueError("affected_service_id must belong to service_scope")
        return self

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> InvestigationScope:
        """Validate a runtime-supplied scope mapping; never accept user input here."""
        prepared = dict(value)
        services = prepared.get("service_scope")
        if isinstance(services, list):
            prepared["service_scope"] = tuple(services)
        return cls.model_validate(prepared)

    def mapping(self) -> dict[str, object]:
        """Return exactly the contract fields, with UTC rendered as ``…Z``."""
        return {
            "scope_policy_version": self.scope_policy_version,
            "investigation_id": self.investigation_id,
            "incident_id": self.incident_id,
            "environment_id": self.environment_id,
            "affected_service_id": self.affected_service_id,
            "service_scope": list(self.service_scope),
            "window_start_utc": format_utc(self.window_start_utc),
            "window_end_utc": format_utc(self.window_end_utc),
            "diagnostic_cutoff_utc": format_utc(self.diagnostic_cutoff_utc),
            "batch_id": self.batch_id,
            "manifest_version": self.manifest_version,
            "retrieval_snapshot_sha256": self.retrieval_snapshot_sha256,
            "retrieval_engine": self.retrieval_engine.mapping(),
            "unit_config_sha256": self.unit_config_sha256,
            "ranking_config_sha256": self.ranking_config_sha256,
            "validity_policy": self.validity_policy,
            "native_retrieval": self.native_retrieval,
        }

    @property
    def scope_sha256(self) -> str:
        """Stable scope identity; a changed cutoff is a different investigation."""
        return (
            "sc1_"
            + hashlib.sha256(canonical_json(self.mapping()).encode("utf-8")).hexdigest()
        )
