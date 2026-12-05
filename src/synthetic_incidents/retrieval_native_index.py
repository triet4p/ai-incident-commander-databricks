"""Plan and guard the optional native AI Search index without executing it.

The native branch is conditional. This module validates endpoint/index/embedding
configuration, states the required confirmation, and decides whether an index
may be queried against a locked derived source. It never creates an endpoint or
index, never starts a sync, and never queries a service. Supplying an endpoint
or index name is configuration, not permission: the planner stays
``BLOCKED_UNAUTHORIZED`` until an explicit authorization reference is present,
because observing or proposing a resource is not an owner decision.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from .retrieval_delta_contract import (
    ENDPOINT_NAME,
    ENDPOINT_TYPES,
    PRIMARY_KEY,
    PROJECT_CATALOG,
    PROJECT_SCHEMA,
    SHA256_HEX,
    SQL_IDENTIFIER,
    SYNC_MODES,
    TEXT_COLUMN,
)
from .retrieval_delta_contract import (
    delta_error as _invalid,
)
from .retrieval_delta_source import SourcePlan

READY_INDEX_STATES = frozenset({"ONLINE", "READY"})


def _digest(value: object, name: str) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or SHA256_HEX.fullmatch(value) is None
    ):
        raise _invalid(
            "READINESS_INVALID", "READINESS", f"Field {name} is not a SHA-256 digest"
        )
    return value


def _validate_index_fqn(value: str) -> str:
    if not isinstance(value, str):
        raise _invalid("NATIVE_CONFIG_INVALID", "NATIVE", "An index name is required")
    parts = value.strip().split(".")
    if len(parts) != 3 or any(SQL_IDENTIFIER.fullmatch(part) is None for part in parts):
        raise _invalid(
            "NATIVE_CONFIG_INVALID",
            "NATIVE",
            "An index must be a three-level catalog.schema.name value",
        )
    if parts[0] != PROJECT_CATALOG or parts[1] != PROJECT_SCHEMA:
        raise _invalid(
            "NATIVE_INDEX_OUT_OF_SCOPE",
            "NATIVE",
            "An index outside the project gold schema is not a project resource",
        )
    if len(parts[2]) > 128:
        raise _invalid("NATIVE_CONFIG_INVALID", "NATIVE", "An index name is too long")
    return ".".join(parts)


@dataclass(frozen=True)
class NativeIndexConfig:
    """Optional native settings; a proposal is never an authorization.

    ``authorization_ref`` must name the owner/user decision that approved the
    exact endpoint, index, embedding endpoint, runtime identity, UC
    privileges, cost/quota ceiling, owner and lifecycle. Without it the
    planner reports ``BLOCKED_UNAUTHORIZED`` even when names are supplied.
    """

    endpoint_name: str | None = None
    index_name: str | None = None
    endpoint_type: str = "STANDARD"
    sync_mode: str = "TRIGGERED"
    embedding_model_endpoint_name: str | None = None
    authorization_ref: str | None = None

    def __post_init__(self) -> None:
        if self.endpoint_type not in ENDPOINT_TYPES:
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "The endpoint type must be STANDARD or STORAGE_OPTIMIZED",
            )
        if self.sync_mode not in SYNC_MODES:
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "The sync mode must be TRIGGERED or CONTINUOUS",
            )
        if self.endpoint_type == "STORAGE_OPTIMIZED" and self.sync_mode != "TRIGGERED":
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "A storage-optimized endpoint supports only triggered sync",
            )
        if (self.endpoint_name is None) != (self.index_name is None):
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "An endpoint and an index name must be supplied together",
            )
        if self.endpoint_name is not None:
            if ENDPOINT_NAME.fullmatch(self.endpoint_name) is None:
                raise _invalid(
                    "NATIVE_CONFIG_INVALID", "NATIVE", "The endpoint name is invalid"
                )
            _validate_index_fqn(self.index_name)
        model = self.embedding_model_endpoint_name
        if model is not None and ENDPOINT_NAME.fullmatch(model) is None:
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "The embedding endpoint name is invalid",
            )
        reference = self.authorization_ref
        if reference is not None and (not reference.strip() or "\x00" in reference):
            raise _invalid(
                "NATIVE_CONFIG_INVALID",
                "NATIVE",
                "The authorization reference is invalid",
            )

    @property
    def configured(self) -> bool:
        return self.endpoint_name is not None and self.index_name is not None

    @property
    def authorized(self) -> bool:
        return self.configured and self.authorization_ref is not None

    def plan(self, plan: SourcePlan) -> dict[str, object]:
        """Describe the native actions without executing any of them."""
        if not self.configured:
            return {
                "status": "NOT_CONFIGURED",
                "configured": False,
                "authorized": False,
                "resource_actions_executed": False,
                "actions": [],
                "note": "The native path is optional; no endpoint or index was selected.",
            }
        parameters = {
            "endpoint_name": self.endpoint_name,
            "index_name": self.index_name,
            "endpoint_type": self.endpoint_type,
            "sync_mode": self.sync_mode,
            "source_table_name": plan.target.fqn,
            "primary_key": PRIMARY_KEY,
            "embedding_source_column": TEXT_COLUMN,
            "embedding_model_endpoint_name": self.embedding_model_endpoint_name,
            "columns_to_sync": list(plan.columns_to_sync),
        }
        if not self.authorized:
            return {
                "status": "BLOCKED_UNAUTHORIZED",
                "configured": True,
                "authorized": False,
                "resource_actions_executed": False,
                "actions": [],
                "index_creation_parameters": parameters,
                "observed_or_proposed_resource_is_not_permission": True,
                "required_confirmation": [
                    "An explicit owner/user decision naming the exact endpoint,",
                    "index, embedding endpoint, runtime identity, UC privileges,",
                    "cost/quota ceiling, owner and cleanup path.",
                ],
            }
        return {
            "status": "READY_FOR_DRY_RUN",
            "configured": True,
            "authorized": True,
            "resource_actions_executed": False,
            "actions": [
                "create_delta_sync_index",
                "start_sync",
                "verify_index_readiness",
                "query_index",
            ],
            "index_creation_parameters": parameters,
            "authorization_ref": self.authorization_ref,
            "note": (
                "This plan only describes actions. Index creation, sync and query "
                "remain separate authorized runtime steps."
            ),
        }


@dataclass(frozen=True)
class IndexExpectation:
    """The exact table/snapshot version an index query must be locked to."""

    index_fqn: str
    source_table: str
    snapshot_sha256: str
    unit_config_sha256: str
    row_count: int
    source_table_version: int | None

    def __post_init__(self) -> None:
        _validate_index_fqn(self.index_fqn)
        if not isinstance(self.source_table, str) or not self.source_table.strip():
            raise _invalid(
                "READINESS_INVALID", "READINESS", "A source table is required"
            )
        _digest(self.snapshot_sha256, "snapshot_sha256")
        _digest(self.unit_config_sha256, "unit_config_sha256")
        if isinstance(self.row_count, bool) or not isinstance(self.row_count, int):
            raise _invalid(
                "READINESS_INVALID", "READINESS", "row_count must be an integer"
            )
        if self.row_count <= 0:
            raise _invalid(
                "READINESS_INVALID", "READINESS", "row_count must be positive"
            )
        version = self.source_table_version
        if version is not None and (
            isinstance(version, bool) or not isinstance(version, int) or version < 0
        ):
            raise _invalid(
                "READINESS_INVALID",
                "READINESS",
                "The source table version must be non-negative",
            )

    @classmethod
    def from_plan(
        cls,
        plan: SourcePlan,
        index_fqn: str,
        *,
        source_table_version: int | None,
    ) -> IndexExpectation:
        return cls(
            index_fqn=index_fqn,
            source_table=plan.target.fqn,
            snapshot_sha256=plan.snapshot_sha256,
            unit_config_sha256=plan.unit_config_sha256,
            row_count=plan.row_count,
            source_table_version=source_table_version,
        )


@dataclass(frozen=True)
class IndexObservation:
    """Observed index state; all fields are read-only facts supplied by a caller."""

    index_fqn: str
    state: str
    source_table: str | None = None
    source_table_version: int | None = None
    indexed_row_count: int | None = None
    snapshot_sha256: str | None = None
    unit_config_sha256: str | None = None
    synced_at_utc: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.index_fqn, str) or not self.index_fqn.strip():
            raise _invalid(
                "READINESS_INVALID", "READINESS", "An observed index name is required"
            )
        if not isinstance(self.state, str) or not self.state.strip():
            raise _invalid(
                "READINESS_INVALID", "READINESS", "An observed index state is required"
            )
        for value in (self.source_table_version, self.indexed_row_count):
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise _invalid(
                    "READINESS_INVALID",
                    "READINESS",
                    "Observed counts and versions must be non-negative",
                )
        for value in (
            self.snapshot_sha256,
            self.unit_config_sha256,
            self.synced_at_utc,
        ):
            if value is not None and not isinstance(value, str):
                raise _invalid(
                    "READINESS_INVALID",
                    "READINESS",
                    "Observed text fields must be strings",
                )


def _observe(
    checks: list[dict[str, object]],
    name: str,
    expected: object,
    observed: object,
    reason: str,
) -> str | None:
    if observed is None:
        checks.append({"check": name, "status": "MISSING", "expected": expected})
        return "SYNC_MARKER_MISSING"
    if observed != expected:
        checks.append(
            {
                "check": name,
                "status": "MISMATCH",
                "expected": expected,
                "observed": observed,
            }
        )
        return reason
    checks.append({"check": name, "status": "PASS", "expected": expected})
    return None


def check_index_readiness(
    expectation: IndexExpectation, observation: IndexObservation
) -> dict[str, object]:
    """Stop before querying when the index is not the locked source version.

    ``INDEX_STALE`` covers both directions: an index synced from an older table
    version and a table that advanced after the sync both break the evidence
    snapshot. There is no best-effort query; callers must sync and observe
    again, or declare ``INDEX_STALE``/``PARTIAL``.
    """
    if not isinstance(expectation, IndexExpectation):
        raise _invalid(
            "READINESS_INVALID", "READINESS", "An index expectation is required"
        )
    if not isinstance(observation, IndexObservation):
        raise _invalid(
            "READINESS_INVALID", "READINESS", "An index observation is required"
        )
    checks: list[dict[str, object]] = []
    stops: list[str] = []

    state = observation.state.strip().upper()
    if state not in READY_INDEX_STATES:
        checks.append(
            {
                "check": "index_state",
                "status": "BLOCKED",
                "expected": sorted(READY_INDEX_STATES),
                "observed": observation.state,
            }
        )
        stops.append("INDEX_NOT_READY")
    else:
        checks.append(
            {
                "check": "index_state",
                "status": "PASS",
                "expected": sorted(READY_INDEX_STATES),
                "observed": observation.state,
            }
        )

    specs = (
        (
            "index_name",
            expectation.index_fqn.lower(),
            observation.index_fqn.lower() or None,
            "INDEX_MISMATCH",
        ),
        (
            "source_table",
            expectation.source_table,
            observation.source_table,
            "INDEX_MISMATCH",
        ),
        (
            "source_table_version",
            expectation.source_table_version,
            observation.source_table_version
            if expectation.source_table_version is not None
            else None,
            "INDEX_STALE",
        ),
        (
            "snapshot_sha256",
            expectation.snapshot_sha256,
            observation.snapshot_sha256,
            "INDEX_STALE",
        ),
        (
            "unit_config_sha256",
            expectation.unit_config_sha256,
            observation.unit_config_sha256,
            "INDEX_STALE",
        ),
        (
            "indexed_row_count",
            expectation.row_count,
            observation.indexed_row_count,
            "INDEX_STALE",
        ),
    )
    for name, expected, observed, reason in specs:
        reason_code = _observe(checks, name, expected, observed, reason)
        if reason_code is not None:
            stops.append(reason_code)

    stop_reason = stops[0] if stops else None
    return {
        "status": "READY" if stop_reason is None else stop_reason,
        "can_query": stop_reason is None,
        "stop_reason": stop_reason,
        "checks": checks,
        "observation": {
            "index_fqn": observation.index_fqn,
            "state": observation.state,
            "source_table": observation.source_table,
            "source_table_version": observation.source_table_version,
            "indexed_row_count": observation.indexed_row_count,
            "snapshot_sha256": observation.snapshot_sha256,
            "unit_config_sha256": observation.unit_config_sha256,
            "synced_at_utc": observation.synced_at_utc,
        },
    }


def native_plan_summary(
    config: NativeIndexConfig,
    plan: SourcePlan,
    *,
    readiness: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Body-free native summary; never claims an action was performed."""
    summary = config.plan(plan)
    if readiness is not None:
        summary["readiness"] = dict(readiness)
    return summary
