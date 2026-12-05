"""Change-data-feed requirement for a conditional Delta Sync source.

A Standard AI Search endpoint requires change data feed on its source table;
tables with row tracking enabled satisfy that automatically. Storage-optimized
endpoints do not require it. The module states the requirement and compares it
with observed table properties without querying Unity Catalog or changing a
table; the notebook decides whether an approved write should set the property.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .retrieval_delta_contract import (
    CDF_PROPERTY,
    ENDPOINT_TYPES,
    ROW_TRACKING_PROPERTY,
)
from .retrieval_delta_contract import (
    delta_error as _invalid,
)

_TRUTHY = frozenset({"true", "1"})


@dataclass(frozen=True)
class CdfRequirement:
    """Change-data-feed requirement derived from the endpoint type."""

    endpoint_type: str
    required: bool
    satisfying_properties: tuple[str, ...]
    table_properties: Mapping[str, str]


def cdf_requirement(endpoint_type: str) -> CdfRequirement:
    """A Standard endpoint needs CDF; storage-optimized does not require it."""
    if endpoint_type not in ENDPOINT_TYPES:
        raise _invalid(
            "NATIVE_CONFIG_INVALID",
            "CDF",
            "The endpoint type must be STANDARD or STORAGE_OPTIMIZED",
        )
    if endpoint_type == "STANDARD":
        return CdfRequirement(
            endpoint_type,
            True,
            (CDF_PROPERTY, ROW_TRACKING_PROPERTY),
            MappingProxyType({CDF_PROPERTY: "true"}),
        )
    return CdfRequirement(endpoint_type, False, (), MappingProxyType({}))


def evaluate_cdf(
    requirement: CdfRequirement, observed_properties: Mapping[str, object]
) -> dict[str, object]:
    """Compare observed table properties with the endpoint requirement.

    ``UNVERIFIED`` is deliberate when neither property is present: absence is
    not proof that tracking is off, and it is also not proof that it is on. A
    write plan may enable CDF explicitly; a sync must not assume it.
    """
    if not isinstance(observed_properties, Mapping):
        raise _invalid("CDF_INVALID", "CDF", "Observed properties must be a mapping")
    observed = {
        str(name).lower(): str(value).strip().lower()
        for name, value in observed_properties.items()
    }
    if not requirement.required:
        return {"status": "NOT_REQUIRED", "endpoint_type": requirement.endpoint_type}
    for name in requirement.satisfying_properties:
        if observed.get(name.lower()) in _TRUTHY:
            return {
                "status": "SATISFIED",
                "endpoint_type": requirement.endpoint_type,
                "satisfied_by": name,
            }
    known = [
        name for name in requirement.satisfying_properties if name.lower() in observed
    ]
    return {
        "status": (
            "MISSING"
            if len(known) == len(requirement.satisfying_properties)
            else "UNVERIFIED"
        ),
        "endpoint_type": requirement.endpoint_type,
        "satisfying_properties": list(requirement.satisfying_properties),
        "observed": observed,
    }


def cdf_plan(requirement: CdfRequirement) -> dict[str, object]:
    """The planned property change, before any table is created or altered."""
    return {
        "endpoint_type": requirement.endpoint_type,
        "required": requirement.required,
        "satisfying_properties": list(requirement.satisfying_properties),
        "planned_table_properties": dict(requirement.table_properties),
        "status": "PLANNED_BY_DDL" if requirement.required else "NOT_REQUIRED",
    }
