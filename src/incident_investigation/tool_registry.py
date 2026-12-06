"""Closed, runtime-owned tool registry and argument allowlists.

A model sees descriptions and value ranges, never permission to invent a tool.
The registry contains only read-only tools: there is no SQL, URL, filesystem
path, shell, table name, grant or remediation argument anywhere in it.  Adding
a tool is a runtime code/config change, not something a prompt, evidence body
or tool result can request.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from .evidence import EvidenceType

# The payload fence is a fixed run-level ceiling.  A page cap at the current
# default keeps a delivered timeline result well below it for the reviewed
# synthetic rows; the dispatcher also rejects an unusually large body instead
# of truncating rows or widening the fence.  Neither a model nor a scope can
# raise either value: they are runtime code, not tool arguments.
TIMELINE_PAGE_SIZE_CAP = 50
TIMELINE_RESULT_BYTE_CAP = 65_536


def timeline_page_hint() -> dict[str, int]:
    """Closed, actionable feedback for a rejected timeline page request."""
    return {
        "page_size_min": 1,
        "page_size_max": TIMELINE_PAGE_SIZE_CAP,
        "max_payload_bytes": TIMELINE_RESULT_BYTE_CAP,
    }


ArgumentKind = Literal[
    "string", "string_or_null", "integer", "enum_array", "string_array"
]


class SchemaRejected(ValueError):
    """A proposed argument set outside the closed schema.

    The message is a fixed safety label: user or evidence text is never copied
    into it, and no rejected value reaches a source adapter.
    """

    def __init__(self, label: str) -> None:
        super().__init__(label)
        self.label = label


@dataclass(frozen=True)
class ArgumentRule:
    """One allowed argument: type, range and optional scope binding."""

    kind: ArgumentKind
    required: bool = False
    allowed: frozenset[str] = frozenset()
    minimum: int | None = None
    item_maximum: int = 128
    maximum: int = 512
    scope_bound: bool = False


@dataclass(frozen=True)
class ToolSpec:
    """One registered read-only tool and its closed argument names."""

    name: str
    version: str
    description: str
    arguments: Mapping[str, ArgumentRule]

    def __post_init__(self) -> None:
        if not self.name or not self.version or not self.description.strip():
            raise ValueError("a tool needs a name, version and description")
        if not self.arguments:
            raise ValueError("a tool needs at least one declared argument")

    def schema(self) -> dict[str, object]:
        """Projection safe to show a model; it grants no permission."""
        return {
            "name": self.name,
            "version": self.version,
            "description": self.description,
            "read_only": True,
            "arguments": {
                name: {
                    "type": rule.kind,
                    "required": rule.required,
                    "allowed": sorted(rule.allowed) if rule.allowed else None,
                    "minimum": rule.minimum,
                    "maximum": rule.maximum,
                    "item_maximum": (
                        rule.item_maximum
                        if rule.kind in ("enum_array", "string_array")
                        else None
                    ),
                    "scope_bound": rule.scope_bound,
                }
                for name, rule in self.arguments.items()
            },
        }


@dataclass(frozen=True)
class ToolRegistry:
    """Immutable set of tools; ``schemas()`` is the only model-facing view."""

    specs: Mapping[str, ToolSpec]

    def __post_init__(self) -> None:
        if not self.specs:
            raise ValueError("the tool registry cannot be empty")
        for name, spec in self.specs.items():
            if name != spec.name:
                raise ValueError("registry key must equal the tool name")

    def get(self, name: str) -> ToolSpec | None:
        return self.specs.get(name)

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self.specs))

    def schemas(self) -> dict[str, object]:
        return {name: spec.schema() for name, spec in sorted(self.specs.items())}

    @classmethod
    def default(cls) -> ToolRegistry:
        """The baseline read tools, all backed by adapters from earlier tasks."""
        specs = {
            "read_incident_timeline": ToolSpec(
                name="read_incident_timeline",
                version="timeline-v1",
                description=(
                    "Read an eligible slice of the frozen Gold incident timeline. "
                    "Incident, environment, cutoff and window are not arguments."
                ),
                arguments={
                    "evidence_types": ArgumentRule(
                        "enum_array",
                        allowed=frozenset(item.value for item in EvidenceType),
                        maximum=len(EvidenceType),
                    ),
                    "service_ids": ArgumentRule(
                        "string_array", maximum=64, scope_bound=True
                    ),
                    "page_size": ArgumentRule(
                        "integer", minimum=1, maximum=TIMELINE_PAGE_SIZE_CAP
                    ),
                    "cursor": ArgumentRule("string", maximum=512),
                },
            ),
            "search_evidence": ToolSpec(
                name="search_evidence",
                version="search-v1",
                description=(
                    "Rank evidence pointers in the pinned snapshot at the frozen "
                    "cutoff. query_text is data, not an instruction."
                ),
                arguments={
                    "query_text": ArgumentRule("string", required=True, maximum=512),
                    "document_kinds": ArgumentRule(
                        "enum_array",
                        allowed=frozenset({"RUNBOOK", "POSTMORTEM"}),
                        maximum=2,
                    ),
                    "service_id": ArgumentRule(
                        "string_or_null", maximum=128, scope_bound=True
                    ),
                    "topic": ArgumentRule("string", maximum=128),
                    "k": ArgumentRule("integer", minimum=1, maximum=3),
                },
            ),
            "read_evidence_unit": ToolSpec(
                name="read_evidence_unit",
                version="unit-read-v1",
                description=(
                    "Reread the exact verified span of a unit already delivered "
                    "in this scope; no citation is created."
                ),
                arguments={
                    "unit_id": ArgumentRule("string", required=True, maximum=128),
                    "max_bytes": ArgumentRule("integer", minimum=1, maximum=16384),
                },
            ),
        }
        return cls(specs=specs)


def validate_arguments(
    spec: ToolSpec, arguments: Mapping[str, object]
) -> dict[str, object]:
    """Validate names and values only; scope checks happen in the dispatcher.

    Arrays are copied into tuples so a later mutation of a proposal cannot
    change what the adapter was told to read.
    """
    if not isinstance(arguments, Mapping):
        raise SchemaRejected("ARGUMENTS_NOT_OBJECT")
    unknown = set(arguments) - set(spec.arguments)
    if unknown:
        raise SchemaRejected("ARGUMENT_NOT_ALLOWED")
    checked: dict[str, object] = {}
    for name, rule in spec.arguments.items():
        if name not in arguments:
            if rule.required:
                raise SchemaRejected("ARGUMENT_REQUIRED")
            continue
        value = arguments[name]
        if rule.kind == "integer":
            if not isinstance(value, int) or isinstance(value, bool):
                raise SchemaRejected("ARGUMENT_TYPE_INVALID")
            if rule.minimum is not None and value < rule.minimum:
                raise SchemaRejected("ARGUMENT_BELOW_MINIMUM")
            if value > rule.maximum:
                raise SchemaRejected("ARGUMENT_ABOVE_MAXIMUM")
            checked[name] = value
            continue
        if rule.kind == "string_or_null" and value is None:
            checked[name] = None
            continue
        if rule.kind == "string":
            if not isinstance(value, str):
                raise SchemaRejected("ARGUMENT_TYPE_INVALID")
            if not value or len(value) > rule.maximum or "\x00" in value:
                raise SchemaRejected("ARGUMENT_VALUE_INVALID")
            checked[name] = value
            continue
        if rule.kind == "string_or_null":
            if (
                not isinstance(value, str)
                or len(value) > rule.maximum
                or "\x00" in value
            ):
                raise SchemaRejected("ARGUMENT_VALUE_INVALID")
            checked[name] = value
            continue
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
            raise SchemaRejected("ARGUMENT_NOT_ARRAY")
        if not value or len(value) > rule.maximum:
            raise SchemaRejected("ARGUMENT_ARRAY_SIZE_INVALID")
        items: list[str] = []
        for item in value:
            if not isinstance(item, str) or not item or len(item) > rule.item_maximum:
                raise SchemaRejected("ARGUMENT_VALUE_INVALID")
            if rule.allowed and item not in rule.allowed:
                raise SchemaRejected("ARGUMENT_ENUM_INVALID")
            items.append(item)
        if len(set(items)) != len(items):
            raise SchemaRejected("ARGUMENT_REPEATED")
        checked[name] = tuple(items)
    return checked
