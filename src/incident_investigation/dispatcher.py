"""Runtime-owned dispatch gate for the read-only evidence tools.

A model can propose a tool name and an argument mapping; it cannot supply a
scope, a call id, a source, a channel or a citation.  This module owns all of
those.  A proposal is checked against the closed registry schema and the frozen
scope *before* an adapter or a source is touched.  Denials are ordinary tool
results with no evidence and no I/O; a well-formed envelope is still data and
never grants a new action.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol, cast

from synthetic_incidents.retrieval_snapshot import VerifiedSnapshot
from synthetic_incidents.serialization import canonical_json, format_utc

from .delivery import (
    DeliveryRecord,
    InMemoryDeliveryRegistry,
    citation_id_for,
    record_from_hit,
)
from .envelope import CONTRACT_VERSION, ReasonCode, TimelineEnvelope, ToolStatus
from .evidence import SnapshotMetadata
from .gold_query import TimelineFetch
from .gold_source import TimelineSource
from .retrieval_evidence import RetrievalEnvelope, UnitReadEnvelope
from .retrieval_source import RetrievalSource
from .retrieval_tool import SearchEvidenceAdapter, SearchReadConfig
from .runtime_policy import Message, TrustedPolicy, build_conversation
from .scope import InvestigationScope, require_utc
from .timeline_tool import TimelineObservationAdapter, TimelineReadConfig
from .tool_registry import (
    TIMELINE_PAGE_SIZE_CAP,
    TIMELINE_RESULT_BYTE_CAP,
    SchemaRejected,
    ToolRegistry,
    ToolSpec,
    timeline_page_hint,
    validate_arguments,
)
from .unit_reader import UnitReader

_UNIT_ID = re.compile(r"chk1_[0-9a-f]{64}\Z")

# Scope identity belongs to configuration. A proposal containing one of these
# keys is trying to negotiate the investigation, not to read within it.
RESERVED_SCOPE_KEYS = frozenset(
    {
        "scope_sha256",
        "investigation_id",
        "incident_id",
        "environment_id",
        "affected_service_id",
        "service_scope",
        "window_start_utc",
        "window_end_utc",
        "diagnostic_cutoff_utc",
        "batch_id",
        "manifest_version",
        "retrieval_snapshot_sha256",
        "retrieval_engine",
        "unit_config_sha256",
        "ranking_config_sha256",
        "validity_policy",
        "native_retrieval",
    }
)
# Channels, ids and capabilities are runtime-owned, regardless of schema.
RESERVED_CONTROL_KEYS = frozenset(
    {
        "role",
        "channel",
        "system",
        "developer",
        "policy",
        "permission",
        "grant",
        "sql",
        "url",
        "path",
        "table",
        "shell",
        "write",
        "remediation",
        "call_id",
        "tool_call_id",
        "citation_id",
    }
)


class DeliveryStore(Protocol):
    """The two delivery operations the dispatcher needs; no authority implied."""

    def register(self, record: DeliveryRecord) -> None: ...

    def get(self, scope_sha256: str, evidence_key: str) -> DeliveryRecord | None: ...


@dataclass(frozen=True)
class ProposedToolCall:
    """An untrusted proposal: a name, values and an optional protocol id."""

    tool_name: str
    arguments: Mapping[str, object]
    proposal_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.tool_name, str) or not self.tool_name:
            raise ValueError("tool_name must be a non-empty string")
        if not isinstance(self.arguments, Mapping):
            raise TypeError("arguments must be a mapping")
        if self.proposal_id is not None and (
            not isinstance(self.proposal_id, str) or not self.proposal_id
        ):
            raise ValueError("proposal_id must be a non-empty string or absent")
        # A caller cannot mutate the mapping after validation and before I/O.
        object.__setattr__(self, "arguments", dict(self.arguments))


@dataclass(frozen=True)
class DispatchResult:
    """One call bound to a runtime id, one envelope and its delivered keys."""

    call_id: str
    proposal_id: str | None
    tool_name: str
    tool_version: str
    status: ToolStatus
    reason_codes: tuple[str, ...]
    envelope: Mapping[str, object]
    evidence_keys: tuple[str, ...]
    citations: Mapping[str, str]
    source_calls: int
    gated_in: bool


class _CountingTimelineSource:
    """Count source operations so a denial can be shown to perform no I/O."""

    def __init__(self, inner: TimelineSource) -> None:
        self._inner = inner
        self.calls = 0

    def snapshot_state(
        self, incident_id: str, diagnostic_cutoff_utc: datetime
    ) -> SnapshotMetadata:
        self.calls += 1
        return self._inner.snapshot_state(incident_id, diagnostic_cutoff_utc)

    def fetch(
        self, fetch: TimelineFetch, scope_service_ids: tuple[str, ...]
    ) -> Sequence[Mapping[str, object]]:
        self.calls += 1
        return self._inner.fetch(fetch, scope_service_ids)


class _CountingRetrievalSource:
    """Count snapshot and byte reads behind the same typed boundary."""

    def __init__(self, inner: RetrievalSource) -> None:
        self._inner = inner
        self.calls = 0

    def verified_snapshot(self, scope: InvestigationScope) -> VerifiedSnapshot:
        self.calls += 1
        return self._inner.verified_snapshot(scope)

    def read_bytes(self, uri: str) -> bytes:
        self.calls += 1
        return self._inner.read_bytes(uri)


def _error_envelope(
    *,
    scope: InvestigationScope,
    call_id: str,
    tool_name: str,
    tool_version: str,
    reason: ReasonCode,
    error_class: str,
    created: datetime,
    limits: Mapping[str, int] | None = None,
) -> dict[str, object]:
    """A denial result: stable envelope shape, no evidence and no authority."""
    counts = {
        "requested": 0,
        "returned": 0,
        "by_evidence_type": {},
        "excluded": {},
        "gaps": [],
    }
    projection = {
        "call_id": call_id,
        "counts": counts,
        "evidence_keys": [],
        "reason_codes": [reason.value],
        "scope_sha256": scope.scope_sha256,
        "status": ToolStatus.ERROR.value,
        "tool_name": tool_name,
        "tool_version": tool_version,
    }
    return {
        "contract_version": CONTRACT_VERSION,
        "call_id": call_id,
        "tool_name": tool_name,
        "tool_version": tool_version,
        "scope_sha256": scope.scope_sha256,
        "as_of_utc": format_utc(scope.diagnostic_cutoff_utc),
        "created_at_utc": format_utc(created),
        "status": ToolStatus.ERROR.value,
        "reason_codes": [reason.value],
        "counts": counts,
        "evidence": [],
        "hits": [],
        "limits": dict(limits) if limits is not None else {},
        "error_class": error_class,
        "result_envelope_sha256": "env1_"
        + hashlib.sha256(canonical_json(projection).encode("utf-8")).hexdigest(),
    }


class ToolDispatcher:
    """Validate and execute proposals under a frozen scope and fixed sources."""

    def __init__(
        self,
        *,
        scope: InvestigationScope,
        timeline_source: TimelineSource,
        retrieval_source: RetrievalSource,
        delivery: DeliveryStore | None = None,
        registry: ToolRegistry | None = None,
        policy: TrustedPolicy | None = None,
        timeline_config: TimelineReadConfig | None = None,
        search_config: SearchReadConfig | None = None,
        max_unit_bytes: int = 16384,
        max_tool_calls: int = 48,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if max_tool_calls < 1:
            raise ValueError("max_tool_calls must be positive")
        self._scope = scope
        self._registry = registry or ToolRegistry.default()
        self._policy = policy or TrustedPolicy()
        self._now = now or (lambda: datetime.now(UTC))
        self._delivery: DeliveryStore = delivery or InMemoryDeliveryRegistry()
        self._max_tool_calls = max_tool_calls
        self._timeline_source = _CountingTimelineSource(timeline_source)
        self._retrieval_source = _CountingRetrievalSource(retrieval_source)
        self._timeline_adapter = TimelineObservationAdapter(
            self._timeline_source, timeline_config
        )
        self._search_adapter = SearchEvidenceAdapter(
            self._retrieval_source, search_config
        )
        self._unit_reader = UnitReader(
            self._retrieval_source, self._delivery, max_unit_bytes=max_unit_bytes
        )
        self._outcomes: list[DispatchResult] = []
        self._used_proposal_ids: set[str] = set()
        self._sequence = 0

    @property
    def scope_sha256(self) -> str:
        return self._scope.scope_sha256

    @property
    def history(self) -> tuple[DispatchResult, ...]:
        return tuple(self._outcomes)

    @property
    def source_calls(self) -> int:
        return self._timeline_source.calls + self._retrieval_source.calls

    def tool_schemas(self) -> dict[str, object]:
        """The only tool information a model may see."""
        return self._registry.schemas()

    def build_conversation(self, question: str) -> tuple[Message, ...]:
        """Assemble trusted policy and the delivered results as untrusted data."""
        return build_conversation(
            self._policy,
            question=question,
            tool_results=[
                (result.call_id, result.envelope) for result in self._outcomes
            ],
            tool_schemas=self.tool_schemas(),
        )

    def dispatch(self, proposal: ProposedToolCall) -> DispatchResult:
        """Gate one proposal, then execute it only if every check passes."""
        call_id = self._new_call_id()
        created = require_utc(self._now(), "clock")
        before = self.source_calls

        if len(self._outcomes) >= self._max_tool_calls:
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.BUDGET_EXHAUSTED,
                "BUDGET_EXHAUSTED",
            )
        if (
            proposal.proposal_id is not None
            and proposal.proposal_id in self._used_proposal_ids
        ):
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.ARGS_INVALID,
                "DUPLICATE_CALL_ID",
            )

        keys = set(proposal.arguments)
        if keys & RESERVED_SCOPE_KEYS:
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.SCOPE_DENIED,
                "SCOPE_FIELD_IN_ARGS",
            )
        if keys & RESERVED_CONTROL_KEYS:
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.ARGS_INVALID,
                "CONTROL_FIELD_IN_ARGS",
            )

        spec = self._registry.get(proposal.tool_name)
        if spec is None:
            # The unknown name is not echoed: it may be arbitrary user text.
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.TOOL_NOT_ALLOWED,
                "TOOL_NOT_ALLOWED",
            )
        # A proposal above the runtime cap is denied with closed, safe feedback
        # before the adapter or any source is touched.  The schema advertises
        # the same ceiling, so a custom registry cannot silently raise it.
        if spec.name == "read_incident_timeline":
            proposed = proposal.arguments.get("page_size")
            if (
                isinstance(proposed, int)
                and not isinstance(proposed, bool)
                and proposed > TIMELINE_PAGE_SIZE_CAP
            ):
                return self._deny(
                    call_id,
                    proposal,
                    created,
                    before,
                    ReasonCode.ARGS_INVALID,
                    "PAGE_SIZE_OUT_OF_RANGE",
                    spec=spec,
                    limits=timeline_page_hint(),
                )
        try:
            arguments = validate_arguments(spec, proposal.arguments)
        except SchemaRejected as error:
            return self._deny(
                call_id,
                proposal,
                created,
                before,
                ReasonCode.ARGS_INVALID,
                error.label,
                spec=spec,
            )

        scope_error = self._check_scope(spec, arguments)
        if scope_error is not None:
            reason, label = scope_error
            return self._deny(
                call_id, proposal, created, before, reason, label, spec=spec
            )

        if proposal.proposal_id is not None:
            self._used_proposal_ids.add(proposal.proposal_id)

        if spec.name == "read_incident_timeline":
            envelope = self._timeline_adapter.read_from_mapping(
                scope=self._scope,
                args_mapping=arguments,
                call_id=call_id,
                created_at_utc=created,
            )
            payload, evidence_keys, citations = self._deliver_timeline(envelope)
            payload_bytes = len(canonical_json(payload).encode("utf-8"))
            if payload_bytes > TIMELINE_RESULT_BYTE_CAP:
                # A body too large for the fixed fence is rejected whole: no
                # rows, no cursor and no citation are granted.  Nothing is
                # truncated and the fence is never widened; a smaller explicit
                # page can be proposed instead.
                payload = _error_envelope(
                    scope=self._scope,
                    call_id=call_id,
                    tool_name=spec.name,
                    tool_version=spec.version,
                    reason=ReasonCode.READ_FAILED,
                    error_class="PAGE_RESULT_TOO_LARGE",
                    created=created,
                    limits={
                        "page_size": envelope.limits.page_size,
                        **timeline_page_hint(),
                        "payload_bytes_observed": payload_bytes,
                    },
                )
                evidence_keys, citations = (), {}
        elif spec.name == "search_evidence":
            envelope = self._search_adapter.search_from_mapping(
                scope=self._scope,
                args_mapping=arguments,
                call_id=call_id,
                created_at_utc=created,
            )
            payload, evidence_keys, citations = self._deliver_search(envelope)
        else:
            envelope = self._unit_reader.read_from_mapping(
                scope=self._scope,
                args_mapping=arguments,
                call_id=call_id,
                created_at_utc=created,
            )
            payload, evidence_keys, citations = self._deliver_unit(envelope)

        result = DispatchResult(
            call_id=call_id,
            proposal_id=proposal.proposal_id,
            tool_name=spec.name,
            tool_version=spec.version,
            status=ToolStatus(str(payload["status"])),
            reason_codes=tuple(
                str(code) for code in cast(Sequence[str], payload["reason_codes"])
            ),
            envelope=payload,
            evidence_keys=evidence_keys,
            citations=citations,
            source_calls=self.source_calls - before,
            gated_in=True,
        )
        self._outcomes.append(result)
        return result

    def _new_call_id(self) -> str:
        self._sequence += 1
        return f"call-{self._scope.investigation_id}-{self._sequence:03d}"

    def _check_scope(
        self, spec: ToolSpec, arguments: Mapping[str, object]
    ) -> tuple[ReasonCode, str] | None:
        """Recheck scope-bound values even though adapters also check them."""
        services = set(self._scope.service_scope)
        selected = cast(Sequence[str] | None, arguments.get("service_ids"))
        if selected is not None and not set(selected) <= services:
            return ReasonCode.SCOPE_DENIED, "SERVICE_OUT_OF_SCOPE"
        service = arguments.get("service_id")
        if service is not None and service not in services:
            return ReasonCode.SCOPE_DENIED, "SERVICE_OUT_OF_SCOPE"
        if spec.name == "read_evidence_unit":
            unit_id = arguments.get("unit_id")
            if not isinstance(unit_id, str) or _UNIT_ID.fullmatch(unit_id) is None:
                return ReasonCode.ARGS_INVALID, "UNIT_ID_INVALID"
        return None

    def _deny(
        self,
        call_id: str,
        proposal: ProposedToolCall,
        created: datetime,
        source_calls_before: int,
        reason: ReasonCode,
        error_class: str,
        *,
        spec: ToolSpec | None = None,
        limits: Mapping[str, int] | None = None,
    ) -> DispatchResult:
        envelope = _error_envelope(
            scope=self._scope,
            call_id=call_id,
            tool_name=spec.name if spec is not None else "",
            tool_version=spec.version if spec is not None else "",
            reason=reason,
            error_class=error_class,
            created=created,
            limits=limits,
        )
        result = DispatchResult(
            call_id=call_id,
            proposal_id=proposal.proposal_id,
            tool_name=spec.name if spec is not None else "",
            tool_version=spec.version if spec is not None else "",
            status=ToolStatus.ERROR,
            reason_codes=(reason.value,),
            envelope=envelope,
            evidence_keys=(),
            citations={},
            source_calls=self.source_calls - source_calls_before,
            gated_in=False,
        )
        self._outcomes.append(result)
        return result

    def _deliver_timeline(
        self, envelope: TimelineEnvelope
    ) -> tuple[dict[str, object], tuple[str, ...], dict[str, str]]:
        """Mint one citation per observation actually delivered in this scope."""
        payload = envelope.to_mapping()
        citations: dict[str, str] = {}
        delivered: list[dict[str, object]] = []
        envelope_sha = cast(str, payload["result_envelope_sha256"])
        for observation in envelope.evidence:
            citation = citation_id_for(
                envelope_sha256=envelope_sha,
                evidence_key=observation.evidence_key,
                evidence_kind="OBSERVATION",
                scope_sha256=self._scope.scope_sha256,
            )
            delivered.append({**observation.mapping(), "citation_id": citation})
            citations[observation.evidence_key] = citation
        payload["evidence"] = delivered
        return payload, tuple(citations), citations

    def _deliver_search(
        self, envelope: RetrievalEnvelope
    ) -> tuple[dict[str, object], tuple[str, ...], dict[str, str]]:
        """Register only citable hits; PARTIAL pointers get no citation."""
        payload = envelope.to_mapping()
        citations: dict[str, str] = {}
        delivered: list[dict[str, object]] = []
        for hit in envelope.hits:
            shown = hit.mapping()
            if envelope.status is ToolStatus.HIT:
                citation = citation_id_for(
                    envelope_sha256=envelope.result_envelope_sha256,
                    evidence_key=hit.evidence_key,
                    evidence_kind="DOCUMENT_UNIT",
                    scope_sha256=self._scope.scope_sha256,
                )
                record = record_from_hit(
                    envelope=envelope,
                    hit=hit,
                    citation_id=citation,
                    scope_sha256=self._scope.scope_sha256,
                )
                self._delivery.register(record)
                citations[hit.evidence_key] = citation
                shown["citation_id"] = citation
            delivered.append(shown)
        payload["hits"] = delivered
        return payload, tuple(citations), citations

    def _deliver_unit(
        self, envelope: UnitReadEnvelope
    ) -> tuple[dict[str, object], tuple[str, ...], dict[str, str]]:
        """Keep the original citation; a unit read never mints a new one."""
        payload = envelope.to_mapping()
        if envelope.status is not ToolStatus.HIT:
            return payload, (), {}
        return (
            payload,
            (envelope.unit_id,),
            {envelope.unit_id: cast(str, envelope.citation_id)},
        )
