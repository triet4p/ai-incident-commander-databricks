"""Observe bounded probe proofs without retaining or exporting content."""

from __future__ import annotations

import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from types import MappingProxyType
from typing import Literal, Protocol

ProofState = Literal["MATCH", "MISMATCH", "UNKNOWN"]

_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9.+_-]{0,63}\Z")
_DEPENDENCY_MODULES = {"pydantic": "pydantic", "mlflow": "mlflow"}

_PUBLIC_EXPECTED_ARGUMENTS = {
    "evidence_types": ("ALERT_EVENT",),
    "service_ids": ("checkout-api",),
    "page_size": 1,
}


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
        if normalized != _PUBLIC_EXPECTED_ARGUMENTS:
            raise ValueError("proof contract is limited to the neutral public case")
        object.__setattr__(
            self,
            "expected_arguments",
            MappingProxyType(dict(_PUBLIC_EXPECTED_ARGUMENTS)),
        )

def _matches_expected_arguments(
    actual: Mapping[str, object], expected: Mapping[str, object]
) -> bool:
    if actual.keys() != expected.keys():
        return False
    for name, expected_value in expected.items():
        actual_value = actual[name]
        if isinstance(expected_value, tuple):
            if not isinstance(actual_value, (list, tuple)) or len(actual_value) != len(
                expected_value
            ):
                return False
            if any(left != right for left, right in zip(actual_value, expected_value)):
                return False
        elif actual_value != expected_value:
            return False
    return True


class ProbeProofTracker:
    """Compare one real read and answer while their operands are in memory.

    Only closed outcomes and citation ids survive the comparison. The one
    selected public value is cleared immediately after answer comparison.
    """

    def __init__(self, contract: ProbeProofContract) -> None:
        self._contract = contract
        self._arguments: ProofState = "UNKNOWN"
        self._value_match: ProofState = "UNKNOWN"
        self._identity: ProofState = "UNKNOWN"
        self._identity_reason = "COMPARISON_SOURCE_NOT_AUTHORIZED"
        self._evidence_value: str | None = None
        self._citations: frozenset[str] = frozenset()
        self._call_id: str | None = None
        self._call_seen = False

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
        matches = (
            proposal.tool_name == self._contract.expected_tool_name
            and _matches_expected_arguments(proposal.arguments, expected)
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

    def projection(self) -> dict[str, str]:
        """Return fixed outcomes and no identity, argument, answer, or value."""
        return {
            "valid_expected_args": self._arguments,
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
