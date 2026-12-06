"""Allowlisted trace projection for one read-only investigation session.

A trace is built from runtime-owned objects only: the frozen scope, the session
turns, the paired call results and the body-free delivery records.  No question,
prompt, message, evidence body, SDK response, header or exception text is an
input to this module's serialization.  Every emitted field is named explicitly
and its value is shape-checked; unknown fields are counted but never copied.

There is exactly one export path (:class:`TraceRecorder.record`) and it is
disabled unless the runtime supplies an :class:`ExportPermit` naming a matching
sink and stating that third-party autolog and raw debug dumps are off.  The
built-in sink keeps filtered JSON in memory: no file, network or SDK sink is
provided, so an SDK/autolog hook can only ever receive an already-filtered
string.  Reopening a real trace on the workspace remains a separate later step.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Protocol, TypeVar, cast

from synthetic_incidents.serialization import canonical_json

from .citation_gate import CitationCheck, FinalAnswer
from .context_delivery import ContextCaps, ContextDelivery
from .envelope import ReasonCode, ToolStatus
from .investigation_session import SessionTurn
from .native_context import ContextMode
from .run_budget import RunBudget
from .scope import VALIDITY_POLICIES, InvestigationScope
from .tool_loop import StopStatus

SCHEMA_VERSION = "investigation-trace-v1"

# Identifiers are deliberately narrow.  Free text cannot impersonate one, and
# a sentinel embedded in a prompt or a document cannot become a trace id.
_TOKEN = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")
_RUN_ID = re.compile(r"run-[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}\Z")
_CALL_ID = re.compile(r"call-[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_SCOPE_ID = re.compile(r"sc1_[0-9a-f]{64}\Z")
_ENVELOPE_ID = re.compile(r"env1_[0-9a-f]{64}\Z")
_CITATION_ID = re.compile(r"cit1_[0-9a-f]{64}\Z")
_EVIDENCE_KEY = re.compile(r"(?:obs1_|chk1_)[0-9a-f]{64}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_UTC = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\Z")

_STATUSES = frozenset(item.value for item in ToolStatus)
_STOPS = frozenset(item.value for item in StopStatus)
_STRATEGIES = frozenset(item.value for item in ContextMode)
_REASONS = frozenset(item.value for item in ReasonCode)
_VALIDITY = frozenset(VALIDITY_POLICIES)

# Fixed operational labels of the loop.  An unknown adapter label is replaced
# by UNLISTED_DETAIL; the original string is never written.
_DETAILS = frozenset(
    {
        "COMPLETED",
        "TIMEOUT",
        "ROUND_LIMIT",
        "CALL_LIMIT",
        "PAYLOAD_LIMIT",
        "REPEATED_INVALID_CALL",
        "CITATION_CHECK_FAILED",
        "EMPTY_STEP",
        "MIXED_STEP",
        "MISSING_PROTOCOL_ID",
        "INVALID_PROTOCOL_ID",
        "RESERVED_PROTOCOL_ID",
        "UNLISTED_DETAIL",
    }
)

T = TypeVar("T")


class TraceRejected(ValueError):
    """A fixed reason for refusing to build a trace; no value is echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class ExportRejected(RuntimeError):
    """A fixed reason for refusing an export; no sink content is echoed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass
class _Drops:
    """Count discarded fields and values without retaining them."""

    count: int = 0

    def add(self, amount: int = 1) -> None:
        self.count += amount


def _nonneg_int(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _nonneg_float(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        result = float(value)
        if math.isfinite(result) and result >= 0:
            return result
    return None


def _boolean(value: object) -> bool | None:
    return value if isinstance(value, bool) else None


def _text(pattern: re.Pattern[str]) -> Callable[[object], str | None]:
    """Build a validator that accepts only the given identifier shape."""

    def check(value: object) -> str | None:
        return value if isinstance(value, str) and pattern.fullmatch(value) else None

    return check


def _validator[T](
    check: Callable[[object], T | None] | re.Pattern[str],
) -> Callable[[object], T | None]:
    """Accept either a value validator or one of the allowlisted id shapes."""
    if isinstance(check, re.Pattern):
        return cast("Callable[[object], T | None]", _text(check))
    return check


_CITATION_TEXT = _text(_CITATION_ID)
_EVIDENCE_TEXT = _text(_EVIDENCE_KEY)
_CALL_TEXT = _text(_CALL_ID)
_ENVELOPE_TEXT = _text(_ENVELOPE_ID)


def _enum(allowed: frozenset[str]) -> Callable[[object], str | None]:
    def check(value: object) -> str | None:
        return value if isinstance(value, str) and value in allowed else None

    return check


class _Fields:
    """The only way a value reaches a serialized record.

    ``required`` fails closed with a fixed code, so a malformed join key can
    never produce a partially linked trace.  ``optional`` drops and counts a
    bad value.  Neither path copies the rejected value into the record or an
    exception message.
    """

    def __init__(self, drops: _Drops) -> None:
        self._drops = drops
        self.data: dict[str, object] = {}

    @property
    def drops(self) -> _Drops:
        return self._drops

    def note(self, amount: int = 1) -> None:
        self._drops.add(amount)

    def required(
        self,
        name: str,
        value: object,
        check: Callable[[object], T | None] | re.Pattern[str],
        code: str,
    ) -> T:
        safe = _validator(check)(value)
        if safe is None:
            raise TraceRejected(code)
        self.data[name] = safe
        return safe

    def optional(
        self,
        name: str,
        value: object,
        check: Callable[[object], T | None] | re.Pattern[str],
    ) -> T | None:
        safe = _validator(check)(value)
        if safe is None:
            self._drops.add()
            return None
        self.data[name] = safe
        return safe

    def enum(
        self,
        name: str,
        value: object,
        allowed: frozenset[str],
        *,
        fallback: str | None = None,
    ) -> str | None:
        safe = _enum(allowed)(value)
        if safe is None:
            self._drops.add()
            if fallback is not None:
                self.data[name] = fallback
            return fallback
        self.data[name] = safe
        return safe

    def text_list(
        self,
        name: str,
        values: object,
        check: Callable[[object], str | None] | re.Pattern[str],
    ) -> list[str]:
        kept: list[str] = []
        validator = _validator(check)
        if isinstance(values, Iterable) and not isinstance(
            values, (str, bytes, Mapping)
        ):
            for item in values:
                safe = validator(item)
                if safe is None:
                    self._drops.add()
                else:
                    kept.append(safe)
        else:
            self._drops.add()
        self.data[name] = kept
        return kept

    def typed_mapping(
        self,
        name: str,
        values: object,
        schema: Mapping[str, Callable[[object], object | None]],
    ) -> dict[str, object]:
        kept: dict[str, object] = {}
        if not isinstance(values, Mapping):
            self._drops.add()
            self.data[name] = kept
            return kept
        for key in values:
            if key not in schema:
                self._drops.add()
        for key in sorted(schema):
            if key not in values:
                continue
            safe = schema[key](values[key])
            if safe is None:
                self._drops.add()
            else:
                kept[key] = safe
        self.data[name] = kept
        return kept

    def put(self, name: str, value: object) -> None:
        self.data[name] = value

    def result(self) -> dict[str, object]:
        return dict(self.data)


class TraceSession(Protocol):
    """The read-only view of a session a trace projection needs."""

    @property
    def session_id(self) -> str: ...

    @property
    def scope_sha256(self) -> str: ...

    @property
    def strategy(self) -> ContextMode: ...

    @property
    def caps(self) -> ContextCaps: ...

    @property
    def turns(self) -> tuple[SessionTurn, ...]: ...


class TraceSink(Protocol):
    """A sink that receives only already-serialized, allowlisted text."""

    @property
    def sink_id(self) -> str: ...

    def write(self, line: str) -> None: ...


@dataclass(frozen=True)
class ExportPermit:
    """Runtime-issued permission for one named sink.

    A permit is not a credential: it is an explicit assertion by the runtime
    that an approved sink was chosen and that SDK/autolog and raw debug dumps
    are off.  Defaults are all denying, so no export happens by accident.
    """

    sink_id: str
    runtime_approved: bool = False
    sdk_autolog_disabled: bool = False
    debug_raw_dump_disabled: bool = False

    @property
    def enabled(self) -> bool:
        return (
            bool(_TOKEN.fullmatch(self.sink_id))
            and self.runtime_approved
            and self.sdk_autolog_disabled
            and self.debug_raw_dump_disabled
        )

    def allows(self, sink: TraceSink) -> bool:
        return self.enabled and self.sink_id == sink.sink_id


class InMemoryTraceSink:
    """Local, in-process sink; deliberately has no file, egress or SDK effect."""

    sink_id = "in-memory"

    def __init__(self) -> None:
        self._lines: list[str] = []

    def write(self, line: str) -> None:
        self._lines.append(line)

    @property
    def lines(self) -> tuple[str, ...]:
        return tuple(self._lines)

    @property
    def records(self) -> tuple[dict[str, object], ...]:
        return tuple(json.loads(line) for line in self._lines)


@dataclass(frozen=True)
class TraceRecord:
    """Immutable, JSON-safe projection; only allowlisted fields are present."""

    schema_version: str
    run_id: str
    investigation_id: str
    session_id: str
    scope_sha256: str
    snapshot: Mapping[str, object]
    config: Mapping[str, object]
    timing_s: float
    usage: Mapping[str, object]
    turns: tuple[Mapping[str, object], ...]
    links: tuple[Mapping[str, object], ...]
    dropped_field_count: int

    def mapping(self) -> dict[str, object]:
        """The single body-free view used for export and for debug display."""
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "investigation_id": self.investigation_id,
            "session_id": self.session_id,
            "scope_sha256": self.scope_sha256,
            "snapshot": dict(self.snapshot),
            "config": dict(self.config),
            "timing_s": self.timing_s,
            "usage": dict(self.usage),
            "turns": [dict(turn) for turn in self.turns],
            "links": [dict(link) for link in self.links],
            "dropped_field_count": self.dropped_field_count,
        }

    def to_json(self) -> str:
        """Canonical JSON: deterministic field order, no raw object leakage."""
        return canonical_json(self.mapping())


@dataclass(frozen=True)
class TraceInputs:
    """Runtime-owned inputs; the model and evidence bodies are not among them."""

    run_id: str
    session: TraceSession
    scope: InvestigationScope
    budget: RunBudget
    model_adapter_config_id: str
    usage: Mapping[str, object] = field(default_factory=dict)


def _snapshot(scope: InvestigationScope, fields: _Fields) -> dict[str, object]:
    """Project only the snapshot identity that pins retrieval and as-of."""
    source = scope.mapping()
    out = _Fields(fields.drops)
    out.required("batch_id", source.get("batch_id"), _TOKEN, "SNAPSHOT_FIELD_INVALID")
    out.required(
        "manifest_version",
        source.get("manifest_version"),
        _TOKEN,
        "SNAPSHOT_FIELD_INVALID",
    )
    out.required(
        "retrieval_snapshot_sha256",
        source.get("retrieval_snapshot_sha256"),
        _SHA256,
        "SNAPSHOT_FIELD_INVALID",
    )
    out.required(
        "diagnostic_cutoff_utc",
        source.get("diagnostic_cutoff_utc"),
        _UTC,
        "SNAPSHOT_FIELD_INVALID",
    )
    out.optional("window_start_utc", source.get("window_start_utc"), _UTC)
    out.optional("window_end_utc", source.get("window_end_utc"), _UTC)
    out.enum("validity_policy", source.get("validity_policy"), _VALIDITY)
    out.optional("native_retrieval", source.get("native_retrieval"), _boolean)
    out.required(
        "unit_config_sha256",
        source.get("unit_config_sha256"),
        _SHA256,
        "SNAPSHOT_FIELD_INVALID",
    )
    out.required(
        "ranking_config_sha256",
        source.get("ranking_config_sha256"),
        _SHA256,
        "SNAPSHOT_FIELD_INVALID",
    )
    engine = source.get("retrieval_engine")
    if not isinstance(engine, Mapping):
        raise TraceRejected("ENGINE_FIELD_INVALID")
    child = _Fields(fields.drops)
    child.required("schema", engine.get("schema"), _TOKEN, "ENGINE_FIELD_INVALID")
    child.required("kind", engine.get("kind"), _TOKEN, "ENGINE_FIELD_INVALID")
    child.required("id", engine.get("id"), _TOKEN, "ENGINE_FIELD_INVALID")
    child.required(
        "config_sha256", engine.get("config_sha256"), _SHA256, "ENGINE_FIELD_INVALID"
    )
    out.put("retrieval_engine", child.result())
    return out.result()


def _config(
    strategy: ContextMode,
    budget: RunBudget,
    adapter_id: object,
    fields: _Fields,
) -> dict[str, object]:
    """Project run config, kept out of the scope hash by contract."""
    out = _Fields(fields.drops)
    out.required(
        "context_strategy", strategy.value, _enum(_STRATEGIES), "STRATEGY_INVALID"
    )
    out.required("max_rounds", budget.max_rounds, _nonneg_int, "BUDGET_INVALID")
    out.required("max_tool_calls", budget.max_tool_calls, _nonneg_int, "BUDGET_INVALID")
    out.required(
        "max_session_tool_calls",
        budget.max_session_tool_calls,
        _nonneg_int,
        "BUDGET_INVALID",
    )
    out.required(
        "max_payload_bytes", budget.max_payload_bytes, _nonneg_int, "BUDGET_INVALID"
    )
    out.required(
        "wall_clock_timeout_s",
        budget.wall_clock_timeout_s,
        _nonneg_float,
        "BUDGET_INVALID",
    )
    out.required(
        "model_request_timeout_s",
        budget.model_request_timeout_s,
        _nonneg_float,
        "BUDGET_INVALID",
    )
    out.required(
        "model_adapter_config_id", adapter_id, _TOKEN, "ADAPTER_CONFIG_INVALID"
    )
    return out.result()


def _citation_pairs(value: object, fields: _Fields) -> list[dict[str, object]]:
    """Keep citation-to-evidence links; discard anything but the two ids."""
    pairs: list[dict[str, object]] = []
    if not isinstance(value, (list, tuple)):
        fields.note()
        return pairs
    for item in value:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            fields.note()
            continue
        evidence_key = _EVIDENCE_TEXT(item[0])
        citation_id = _CITATION_TEXT(item[1])
        if evidence_key is None or citation_id is None:
            fields.note()
            continue
        pairs.append({"evidence_key": evidence_key, "citation_id": citation_id})
    return pairs


def _grants(check: CitationCheck | None, fields: _Fields) -> list[dict[str, object]]:
    """Keep only grant identifiers; claim text and scope claims are ignored."""
    if check is None:
        return []
    result: list[dict[str, object]] = []
    for citation_id, grant in sorted(check.grants.items()):
        citation = _CITATION_TEXT(citation_id)
        evidence = _EVIDENCE_TEXT(grant.evidence_key)
        call = _CALL_TEXT(grant.call_id)
        envelope = _ENVELOPE_TEXT(grant.envelope_sha256)
        if citation is None or evidence is None or call is None or envelope is None:
            fields.note()
            continue
        result.append(
            {
                "citation_id": citation,
                "evidence_key": evidence,
                "call_id": call,
                "envelope_sha256": envelope,
            }
        )
    return result


def _claim_count(answer: FinalAnswer | None) -> int:
    """Count answer sections without ever retaining a claim's text."""
    if answer is None:
        return 0
    return sum(
        len(getattr(answer, name))
        for name in ("observed", "timeline", "hypotheses", "gaps", "next_reads")
    )


def _result(
    delivery: ContextDelivery,
    envelope: Mapping[str, object],
    fields: _Fields,
    links: list[dict[str, object]],
    turn_index: int,
) -> dict[str, object]:
    """Project one delivered call and link it to its result and citations."""
    out = _Fields(fields.drops)
    call_id = out.required("call_id", delivery.call_id, _CALL_ID, "CALL_ID_INVALID")
    envelope_id = out.required(
        "envelope_sha256", delivery.envelope_sha256, _ENVELOPE_ID, "ENVELOPE_INVALID"
    )
    out.enum("status", delivery.status, _STATUSES)
    out.optional("tool_name", delivery.tool_name, _TOKEN)
    out.optional("delivered", delivery.delivered, _boolean)
    out.optional("citable", delivery.citable, _boolean)
    out.optional("payload_bytes", delivery.payload_bytes, _nonneg_int)
    keys = out.text_list("evidence_keys", delivery.evidence_keys, _EVIDENCE_KEY)
    citations = _citation_pairs(delivery.citations, out)
    out.put("citations", citations)
    # These two mappings are copied key by key from a fixed schema: a hostile
    # SDK usage/args mapping cannot smuggle text into the trace.
    out.typed_mapping("limits_applied", delivery.limits_applied, _LIMIT_SCHEMA)
    out.typed_mapping("usage", envelope.get("usage"), _USAGE_SCHEMA)

    links.append(
        {"kind": "TURN_CALL", "from": f"turn:{turn_index}", "to": f"call:{call_id}"}
    )
    links.append(
        {
            "kind": "CALL_RESULT",
            "from": f"call:{call_id}",
            "to": f"result:{envelope_id}",
        }
    )
    for key in keys:
        links.append(
            {
                "kind": "RESULT_EVIDENCE",
                "from": f"result:{envelope_id}",
                "to": f"evidence:{key}",
            }
        )
    for pair in citations:
        links.append(
            {
                "kind": "EVIDENCE_CITATION",
                "from": f"evidence:{pair['evidence_key']}",
                "to": f"citation:{pair['citation_id']}",
            }
        )
    return out.result()


def _turn(
    turn: SessionTurn,
    fields: _Fields,
    links: list[dict[str, object]],
    envelopes: Mapping[str, Mapping[str, object]],
    run_id: str,
) -> dict[str, object]:
    """Project one turn's observable outcome and its call/result records."""
    out = _Fields(fields.drops)
    index = out.required("turn_index", turn.index, _nonneg_int, "TURN_INDEX_INVALID")
    links.append({"kind": "RUN_TURN", "from": f"run:{run_id}", "to": f"turn:{index}"})
    out.enum("strategy", turn.strategy.value, _STRATEGIES)
    out.enum("stop", turn.run.stop.value, _STOPS)
    out.text_list("reason_codes", turn.run.reason_codes, _enum(_REASONS))
    # A model-adapter failure label is arbitrary text; keep a fixed label.
    out.enum("detail", turn.run.detail, _DETAILS, fallback="UNLISTED_DETAIL")
    for name in ("rounds", "calls", "source_calls"):
        out.optional(name, getattr(turn.run, name), _nonneg_int)
    out.optional("elapsed_s", turn.run.elapsed_s, _nonneg_float)
    out.put("answer_present", turn.run.answer is not None)
    out.put("claim_count", _claim_count(turn.run.answer))
    check = turn.run.citation_check
    if check is not None:
        out.put("citation_passed", check.passed)
        out.put("finding_count", len(check.findings))
    out.put("granted_citations", _grants(check, out))
    out.text_list("reused_call_ids", turn.reused_call_ids, _CALL_ID)
    results = [
        _result(
            delivery,
            envelopes.get(delivery.call_id, {}),
            out,
            links,
            index,
        )
        for delivery in turn.deliveries
    ]
    out.put("results", results)
    return out.result()


def _paired_envelopes(
    turns: tuple[SessionTurn, ...],
) -> dict[str, Mapping[str, object]]:
    """Index envelopes by runtime call id; their bodies are never read."""
    result: dict[str, Mapping[str, object]] = {}
    for turn in turns:
        for paired in turn.run.paired_results:
            if isinstance(paired.envelope, Mapping):
                result[paired.call_id] = paired.envelope
    return result


def _elapsed(turns: tuple[SessionTurn, ...], drops: _Drops) -> float:
    """Sum observed elapsed times; an unobservable value is dropped and counted."""
    total = 0.0
    for turn in turns:
        value = _nonneg_float(turn.run.elapsed_s)
        if value is None:
            drops.add()
        else:
            total += value
    return round(total, 6)


# The only numeric metadata keys a project tool envelope may carry.  A usage or
# limits mapping from an SDK response can hold arbitrary text; unknown keys are
# counted and discarded, never serialized.
_LIMIT_SCHEMA: dict[str, Callable[[object], object | None]] = {
    "page_size": _nonneg_int,
    "max_rows_per_call": _nonneg_int,
    "selected_columns": _nonneg_int,
    "lookahead_rows": _nonneg_int,
    "cursor_issued": _boolean,
}
_USAGE_SCHEMA: dict[str, Callable[[object], object | None]] = {
    "rows": _nonneg_int,
    "bytes": _nonneg_int,
    "duration_ms": _nonneg_int,
    "input_tokens": _nonneg_int,
    "output_tokens": _nonneg_int,
    "total_tokens": _nonneg_int,
}


def build_trace_record(inputs: TraceInputs) -> TraceRecord:
    """Project a session into one body-free, deterministically linked record."""
    session, scope, budget = inputs.session, inputs.scope, inputs.budget
    if scope.scope_sha256 != session.scope_sha256:
        raise TraceRejected("SCOPE_MISMATCH")
    session_caps = (
        session.caps.max_rounds,
        session.caps.max_tool_calls,
        session.caps.max_payload_bytes,
    )
    budget_caps = (
        budget.max_rounds,
        budget.max_tool_calls,
        budget.max_payload_bytes,
    )
    if session_caps != budget_caps:
        raise TraceRejected("BUDGET_MISMATCH")

    drops = _Drops()
    fields = _Fields(drops)
    run_id = fields.required("run_id", inputs.run_id, _RUN_ID, "RUN_ID_INVALID")
    investigation_id = fields.required(
        "investigation_id", scope.investigation_id, _TOKEN, "INVESTIGATION_ID_INVALID"
    )
    session_id = fields.required(
        "session_id", session.session_id, _TOKEN, "SESSION_ID_INVALID"
    )
    scope_id = fields.required(
        "scope_sha256", session.scope_sha256, _SCOPE_ID, "SCOPE_INVALID"
    )
    snapshot = _snapshot(scope, fields)
    config = _config(session.strategy, budget, inputs.model_adapter_config_id, fields)
    usage = fields.typed_mapping("usage", inputs.usage, _USAGE_SCHEMA)

    links: list[dict[str, object]] = [
        {"kind": "RUN_SCOPE", "from": f"run:{run_id}", "to": f"scope:{scope_id}"}
    ]
    envelopes = _paired_envelopes(session.turns)
    turns = tuple(
        _turn(turn, fields, links, envelopes, run_id) for turn in session.turns
    )
    return TraceRecord(
        schema_version=SCHEMA_VERSION,
        run_id=run_id,
        investigation_id=investigation_id,
        session_id=session_id,
        scope_sha256=scope_id,
        snapshot=snapshot,
        config=config,
        timing_s=_elapsed(session.turns, drops),
        usage=usage,
        turns=turns,
        links=tuple(links),
        dropped_field_count=drops.count,
    )


class TraceRecorder:
    """The single export choke point; a sink only ever receives filtered JSON."""

    def __init__(
        self, *, sink: TraceSink | None = None, permit: ExportPermit | None = None
    ) -> None:
        if sink is not None and (permit is None or not permit.allows(sink)):
            raise ExportRejected("SINK_NOT_APPROVED")
        self._sink = sink
        self._last: TraceRecord | None = None

    def project(self, inputs: TraceInputs) -> TraceRecord:
        """Build a filtered record locally without any export side effect."""
        return build_trace_record(inputs)

    def record(self, inputs: TraceInputs) -> TraceRecord:
        """Serialize first, then write only if a permitted sink was supplied."""
        record = self.project(inputs)
        if self._sink is None:
            raise ExportRejected("EXPORT_DISABLED")
        self._sink.write(record.to_json())
        self._last = record
        return record

    def debug_view(self) -> dict[str, object]:
        """The only debug surface: the same filtered mapping, never raw objects."""
        return self._last.mapping() if self._last is not None else {}
