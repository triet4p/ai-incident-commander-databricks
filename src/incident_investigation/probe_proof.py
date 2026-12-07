"""Observe bounded probe proofs without retaining or exporting content."""

from __future__ import annotations

import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from importlib.metadata import PackageNotFoundError, version
from types import MappingProxyType
from typing import Literal, Protocol

from .evidence import SnapshotMetadata, SnapshotState
from .scope import InvestigationScope

ProofState = Literal["MATCH", "MISMATCH", "UNKNOWN"]

_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9.+_-]{0,63}\Z")
_DEPENDENCY_MODULES = {"pydantic": "pydantic", "mlflow": "mlflow"}

_PROOF_ARGUMENT_KEYS = frozenset({"evidence_types", "service_ids", "page_size"})
_PROOF_EVIDENCE_TYPES = ("ALERT_EVENT",)
_PROOF_PAGE_SIZE = 1
_SNAPSHOT_DIGEST = re.compile(r"sn1_[0-9a-f]{64}\Z")



class _Proposal(Protocol):
    tool_name: str
    arguments: Mapping[str, object]


class _PairedResult(Protocol):
    call_id: str
    tool_name: str
    status: object
    gated_in: bool
    envelope: Mapping[str, object]
    citations: Mapping[str, str]


class _Message(Protocol):
    content: object


class _Claim(Protocol):
    text: str
    citations: Sequence[str]


class _Answer(Protocol):
    def claims(self) -> Sequence[tuple[str, _Claim]]: ...

class _SnapshotSource(Protocol):
    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata: ...



@dataclass(frozen=True)
class ProbeProofContract:
    """Public synthetic contract for one model-proposed timeline read."""

    expected_tool_name: str
    expected_arguments: Mapping[str, object]
    value_field: str = "observation_summary"

    def __post_init__(self) -> None:
        if self.expected_tool_name != "read_incident_timeline":
            raise ValueError("proof contract requires the timeline read tool")
        if self.value_field != "observation_summary":
            raise ValueError("proof contract permits only observation_summary")
        normalized = {
            key: tuple(value) if isinstance(value, (list, tuple)) else value
            for key, value in self.expected_arguments.items()
        }
        if normalized.keys() != _PROOF_ARGUMENT_KEYS:
            raise ValueError("proof contract requires the closed timeline argument set")
        if normalized["evidence_types"] != _PROOF_EVIDENCE_TYPES:
            raise ValueError("proof contract permits only ALERT_EVENT evidence")
        service_ids = normalized["service_ids"]
        if (
            not isinstance(service_ids, tuple)
            or len(service_ids) != 1
            or not isinstance(service_ids[0], str)
            or not service_ids[0].strip()
        ):
            raise ValueError("proof contract requires exactly one scoped service")
        if (
            type(normalized["page_size"]) is not int
            or normalized["page_size"] != _PROOF_PAGE_SIZE
        ):
            raise ValueError("proof contract permits exactly one timeline row")
        object.__setattr__(
            self, "expected_arguments", MappingProxyType(normalized)
        )

def _scalar_type(value: object) -> str:
    if value is None:
        return "null"
    if type(value) is bool:
        return "boolean"
    if type(value) is int:
        return "integer"
    if type(value) is float:
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (list, tuple)):
        return "array"
    if isinstance(value, Mapping):
        return "object"
    return "unsupported"


def _argument_type(value: object) -> str:
    if isinstance(value, (list, tuple)):
        if len(value) == 1:
            return f"array[{_scalar_type(value[0])}]"
        return "array"
    return _scalar_type(value)


def _compare_argument_value(actual: object, expected: object) -> str:
    if isinstance(expected, tuple):
        if not isinstance(actual, (list, tuple)):
            return "TYPE_MISMATCH"
        if len(actual) != len(expected):
            return "VALUE_MISMATCH"
        if any(
            type(left) is not type(right)
            for left, right in zip(actual, expected)
        ):
            return "TYPE_MISMATCH"
        return "MATCH" if tuple(actual) == expected else "VALUE_MISMATCH"
    if type(actual) is not type(expected):
        return "TYPE_MISMATCH"
    return "MATCH" if actual == expected else "VALUE_MISMATCH"


def _compare_expected_arguments(
    actual: Mapping[str, object], expected: Mapping[str, object]
) -> tuple[bool, dict[str, object]]:
    diagnostics: dict[str, object] = {}
    keys_match = actual.keys() == expected.keys()
    all_values_match = True
    for name, expected_value in expected.items():
        if name not in actual:
            actual_type = "missing"
            state = "MISSING"
        else:
            actual_value = actual[name]
            actual_type = _argument_type(actual_value)
            state = _compare_argument_value(actual_value, expected_value)
        diagnostics[name] = {
            "expected_type": _argument_type(expected_value),
            "actual_type": actual_type,
            "state": state,
        }
        all_values_match = all_values_match and state == "MATCH"
    diagnostics["unexpected_keys"] = (
        "PRESENT" if any(name not in expected for name in actual) else "NONE"
    )
    return keys_match and all_values_match, diagnostics


def _matches_expected_arguments(
    actual: Mapping[str, object], expected: Mapping[str, object]
) -> bool:
    matches, _ = _compare_expected_arguments(actual, expected)
    return matches


class ProbeScopeNotPublished(ValueError):
    """A probe scope has no verified, nonempty published Gold snapshot."""

    code = "PROOF_REQUIRES_PUBLISHED_SCOPE"

    def __init__(self) -> None:
        super().__init__(self.code)


def require_published_probe_snapshot(
    scope: InvestigationScope, source: _SnapshotSource
) -> str:
    """Return the exact snapshot digest only when this scope is published."""
    metadata = source.snapshot_state(
        scope.incident_id, scope.diagnostic_cutoff_utc
    )
    digest = metadata.snapshot_sha256
    if (
        metadata.state is not SnapshotState.PUBLISHED
        or type(metadata.row_count) is not int
        or metadata.row_count < 1
        or not isinstance(digest, str)
            or _SNAPSHOT_DIGEST.fullmatch(digest) is None
    ):
        raise ProbeScopeNotPublished()
    return digest


class ProbeProofTracker:
    """Compare one real read and answer while their operands are in memory.

    Only closed outcomes and citation ids survive the comparison. The one
    selected public value is cleared immediately after answer comparison.
    """

    def __init__(self, contract: ProbeProofContract) -> None:
        self._contract = contract
        self._arguments: ProofState = "UNKNOWN"
        self._argument_checks: dict[str, object] = {"state": "UNKNOWN"}
        self._value_match: ProofState = "UNKNOWN"
        self._scope_verified: ProofState = "UNKNOWN"
        self._identity: ProofState = "UNKNOWN"
        self._identity_reason = "COMPARISON_SOURCE_NOT_AUTHORIZED"
        self._evidence_value: str | None = None
        self._citations: frozenset[str] = frozenset()
        self._call_id: str | None = None
        self._call_seen = False

    def observe_scope_verified(self, snapshot_sha256: str) -> None:
        """Record only that preflight found a nonempty, fingerprinted snapshot."""
        self._scope_verified = (
            "MATCH"
            if isinstance(snapshot_sha256, str)
            and _SNAPSHOT_DIGEST.fullmatch(snapshot_sha256) is not None
            else "MISMATCH"
        )

    def observe_call(
        self,
        proposal: _Proposal,
        paired: _PairedResult,
        pre_call_messages: Sequence[_Message],
        *,
        delivered: bool,
    ) -> None:
        """Check the actual dispatch and delivered result for this proposal."""
        if self._call_seen:
            return
        self._call_seen = True
        expected = self._contract.expected_arguments
        arguments_match, argument_checks = _compare_expected_arguments(
            proposal.arguments, expected
        )
        argument_checks["tool_name"] = (
            "MATCH"
            if proposal.tool_name == self._contract.expected_tool_name
            else "MISMATCH"
        )
        argument_checks["paired_tool_name"] = (
            "MATCH"
            if paired.tool_name == self._contract.expected_tool_name
            else "MISMATCH"
        )
        argument_checks["gated_in"] = "MATCH" if paired.gated_in else "MISMATCH"
        self._argument_checks = argument_checks
        matches = (
            proposal.tool_name == self._contract.expected_tool_name
            and arguments_match
            and paired.tool_name == self._contract.expected_tool_name
            and paired.gated_in
        )
        self._arguments = "MATCH" if matches else "MISMATCH"
        if not matches or not delivered:
            return

        status = getattr(paired.status, "value", paired.status)
        evidence = paired.envelope.get("evidence")
        if status != "HIT" or not isinstance(evidence, list) or not evidence:
            return
        first = evidence[0]
        if not isinstance(first, Mapping):
            return
        value = first.get(self._contract.value_field)
        if not isinstance(value, str) or not value:
            return

        for message in pre_call_messages:
            content = message.content
            if not isinstance(content, str):
                return
            if value in content:
                self._value_match = "MISMATCH"
                return

        self._evidence_value = value
        self._call_id = paired.call_id
        self._citations = frozenset(paired.citations.values())

    def observe_answer(self, answer: _Answer, *, citation_passed: bool) -> None:
        """Compare a published claim to the value from its delivered call."""
        value = self._evidence_value
        if value is None:
            return
        self._value_match = (
            "MATCH"
            if citation_passed
            and self._call_id is not None
            and any(
                section in {"OBSERVED", "TIMELINE"}
                and value in claim.text
                and bool(self._citations.intersection(claim.citations))
                for section, claim in answer.claims()
            )
            else "MISMATCH"
        )
        self._evidence_value = None

    def observe_identity(self, observed: str | None, expected: str | None) -> None:
        """Compare only when an approved expected identity was supplied."""
        if observed is None or expected is None:
            self._identity = "UNKNOWN"
            self._identity_reason = "COMPARISON_SOURCE_NOT_AUTHORIZED"
        else:
            self._identity = "MATCH" if observed == expected else "MISMATCH"
            self._identity_reason = ""

    def projection(self) -> dict[str, object]:
        """Return closed argument outcomes/types, never argument values."""
        return {
            "published_scope": self._scope_verified,
            "valid_expected_args": self._arguments,
            "argument_checks": self._argument_checks,
            "synthetic_value_match": self._value_match,
            "runtime_identity": self._identity,
            "runtime_identity_reason": self._identity_reason,
        }


def observe_runtime_dependencies() -> dict[str, object]:
    """Observe import presence and installed versions of declared packages."""
    observations: dict[str, object] = {}
    for package, module in _DEPENDENCY_MODULES.items():
        try:
            installed_version = version(package)
        except PackageNotFoundError:
            installed_version = ""
        if not _VERSION.fullmatch(installed_version):
            installed_version = ""
        observations[package] = {
            "imported": module in sys.modules,
            "installed_version": installed_version,
        }
    return observations


def build_proof_projection(
    tracker: ProbeProofTracker | None = None,
    dependencies: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Project tracker outcomes and allowlisted runtime dependency metadata."""
    proof = (
        tracker.projection()
        if tracker is not None
        else {
            "valid_expected_args": "UNKNOWN",
            "synthetic_value_match": "UNKNOWN",
            "runtime_identity": "UNKNOWN",
            "runtime_identity_reason": "COMPARISON_SOURCE_NOT_AUTHORIZED",
        }
    )
    return {
        **proof,
        "dependencies": dict(dependencies)
        if dependencies is not None
        else observe_runtime_dependencies(),
    }
