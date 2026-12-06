"""Runtime-owned opt-in policy and the read-only native readiness observation.

The native path is not part of the baseline: ``NativeBranchPolicy`` is disabled
unless a runtime supplies an approved, fully pinned configuration.  Readiness
is a *separate* guard from the application as-of guard.  It reuses the source
table version guard already published for the project-owned Delta Sync index,
and additionally requires an explicit ready marker, the runtime identity and a
read/query permission observation.  Missing markers stop before any query; an
``ONLINE`` index alone is never treated as a ready marker.

No module here calls Databricks.  Observations are values supplied by a caller
that has performed the allowed read-only checks; they are never inferred from
an index name, a screenshot or a previous run.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import cast

from pydantic import BaseModel, ConfigDict, Field, model_validator

from synthetic_incidents.retrieval_native_index import (
    READY_INDEX_STATES,
    IndexExpectation,
    IndexObservation,
    check_index_readiness,
)

CAN_QUERY = "CAN_QUERY"

# Provenance of every marker is part of the guard, not decorative metadata.
# For a TRIGGERED index the source version comes from the REST marker, not from
# the index summary; snapshot/config/row identity comes from observed index rows.
REQUIRED_MARKERS = (
    "state",
    "source_table_version",
    "snapshot_sha256",
    "unit_config_sha256",
    "indexed_row_count",
    "principal",
)


class NativeBranchPolicy(BaseModel):
    """Frozen, runtime-owned decision to allow the native candidate branch.

    Defaults are intentionally unusable: a caller must opt in with a complete
    identity (exact index, source table version, snapshot/config pins, row
    count and approved principal).  ``enabled=True`` without those pins is a
    configuration error, not a best-effort query.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = False
    index_fqn: str = ""
    source_table: str = ""
    source_table_version: int | None = None
    snapshot_sha256: str = ""
    unit_config_sha256: str = ""
    row_count: int = 0
    principal: str = ""
    query_permission: str = ""
    marker_sources: dict[str, str] = Field(default_factory=dict)
    authorization_ref: str = ""

    @model_validator(mode="after")
    def _complete_when_enabled(self) -> NativeBranchPolicy:
        if not self.enabled:
            return self
        required_text = (
            self.index_fqn,
            self.source_table,
            self.snapshot_sha256,
            self.unit_config_sha256,
            self.principal,
            self.authorization_ref,
        )
        if any(not value.strip() for value in required_text):
            raise ValueError("an enabled native policy needs a complete identity")
        if self.query_permission != CAN_QUERY:
            raise ValueError("an enabled native policy needs CAN_QUERY permission")
        if self.row_count <= 0:
            raise ValueError("row_count must be positive")
        if self.source_table_version is None or self.source_table_version < 0:
            raise ValueError(
                "source_table_version must be a pinned non-negative version"
            )
        missing = [
            name for name in REQUIRED_MARKERS if not self.marker_sources.get(name)
        ]
        if missing:
            raise ValueError("marker provenance is missing")
        return self

    def expectation(self) -> IndexExpectation:
        """Build the S03 expectation; invalid pins fail before any query."""
        return IndexExpectation(
            index_fqn=self.index_fqn,
            source_table=self.source_table,
            snapshot_sha256=self.snapshot_sha256,
            unit_config_sha256=self.unit_config_sha256,
            row_count=self.row_count,
            source_table_version=self.source_table_version,
        )


@dataclass(frozen=True)
class NativeReadinessObservation:
    """Read-only facts gathered for one investigation, supplied by the runtime.

    ``ready`` must be the normalized boolean from the index observation.  A
    raw detailed state such as ``ONLINE_NO_PENDING_UPDATE`` is deliberately not
    accepted as readiness: it describes an update, not a verified sync marker.
    """

    index_fqn: str
    state: str
    ready: bool = False
    source_table: str | None = None
    source_table_version: int | None = None
    indexed_row_count: int | None = None
    snapshot_sha256: str | None = None
    unit_config_sha256: str | None = None
    synced_at_utc: str | None = None
    principal: str | None = None
    query_permission: str | None = None
    marker_sources: Mapping[str, str] = field(default_factory=dict)

    def index_observation(self) -> IndexObservation:
        """Normalize readiness for the S03 version-locked guard."""
        upper = self.state.strip().upper()
        state = (
            "READY"
            if self.ready
            else (upper if upper not in READY_INDEX_STATES else "NOT_READY")
        )
        return IndexObservation(
            index_fqn=self.index_fqn,
            state=state,
            source_table=self.source_table,
            source_table_version=self.source_table_version,
            indexed_row_count=self.indexed_row_count,
            snapshot_sha256=self.snapshot_sha256,
            unit_config_sha256=self.unit_config_sha256,
            synced_at_utc=self.synced_at_utc,
        )


@dataclass(frozen=True)
class ReadinessResult:
    """Fail-closed outcome of the readiness/freshness guard."""

    status: str
    can_query: bool
    stop_reason: str | None
    checks: tuple[Mapping[str, object], ...] = ()
    marker_sources: Mapping[str, str] = field(default_factory=dict)

    def mapping(self) -> dict[str, object]:
        return {
            "status": self.status,
            "can_query": self.can_query,
            "stop_reason": self.stop_reason,
            "checks": [dict(check) for check in self.checks],
            "marker_sources": dict(sorted(self.marker_sources.items())),
        }


def _stop(reason: str) -> ReadinessResult:
    return ReadinessResult(status=reason, can_query=False, stop_reason=reason)


def check_readiness(
    policy: NativeBranchPolicy, observation: NativeReadinessObservation
) -> ReadinessResult:
    """Stop before a query unless identity, markers and permissions all match.

    The order matters: policy first, marker provenance second, runtime identity
    third, then the S03 table-version/hash/row checks.  No observation is
    guessed and no failed check is allowed to degrade into a query.
    """
    if not policy.enabled:
        return _stop("NATIVE_DISABLED")

    missing = [
        name
        for name in REQUIRED_MARKERS
        if not str(observation.marker_sources.get(name, "")).strip()
    ]
    if missing:
        return _stop("SYNC_MARKER_MISSING")
    if (
        observation.principal != policy.principal
        or observation.query_permission != policy.query_permission
    ):
        return _stop("SCOPE_DENIED")
    try:
        expectation = policy.expectation()
        raw = check_index_readiness(expectation, observation.index_observation())
    except Exception as error:  # noqa: BLE001 - guard errors may be any type
        del error  # raw messages can quote names; only the class is reported
        return _stop("NATIVE_CONFIG_INVALID")

    stop_reason = raw["stop_reason"]
    return ReadinessResult(
        status=str(raw["status"]),
        can_query=bool(raw["can_query"]),
        stop_reason=None if stop_reason is None else str(stop_reason),
        checks=tuple(
            dict(check) for check in cast(Sequence[Mapping[str, object]], raw["checks"])
        ),
        marker_sources=dict(observation.marker_sources),
    )
