"""Build the notebook exit payload exposed by the Databricks Jobs API.

For a notebook task, ``GET /api/2.0/jobs/runs/get-output`` returns the value
passed to ``dbutils.notebook.exit``; cell ``print()`` output is not available
through that endpoint.  This module projects the turns that the reviewed loop
actually ran into one JSON-safe payload: which provider route was configured
and whether a model step completed, the tool calls and their paired results,
whether an answer was published, and the stop status.

Every field is re-validated against a closed vocabulary or an identifier/hash
shape before it enters the payload.  Question text, claim text, evidence
bodies, headers, secret references/values and evaluation labels are never read
here.  A terminated ``SUCCESS`` run only means the notebook completed; the
payload, not the job state, is the evidence about the investigation outcome.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping

from .envelope import ReasonCode, ToolStatus
from .notebook_entrypoint import InvestigationEntrypoint
from .probe_proof import build_proof_projection
from .safe_trace import TraceRecord
from .tool_loop import StopStatus

PROBE_RESULT_SCHEMA = "investigation-probe-result/v1"

_IDENTIFIER = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")
_HASH = re.compile(r"[0-9a-f]{64}\Z")
_VERSION = re.compile(r"[A-Za-z][A-Za-z0-9._:/-]{0,63}\Z")

_STOPS = frozenset(item.value for item in StopStatus)
_TOOL_STATUSES = frozenset(item.value for item in ToolStatus)
_REASONS = frozenset(item.value for item in ReasonCode)
_USAGE_KEYS = ("input_tokens", "output_tokens", "total_tokens")
_FAILED_FINISH_REASON_CLASSES = frozenset({"LENGTH"})
_ANSWER_REJECTION_SUBTYPES = frozenset(
    {
        "INVALID_JSON",
        "ROOT_NOT_OBJECT",
        "SECTION_NOT_ARRAY",
        "CLAIM_NOT_OBJECT",
        "CLAIM_TEXT_INVALID",
        "CLAIM_CITATIONS_INVALID",
        "CLAIM_SCOPE_INVALID",
    }
)
_ANSWER_FINISH_REASON_CLASSES = frozenset(
    {"MISSING", "STOP", "TOOL_CALLS", "LENGTH", "CONTENT_FILTER", "OTHER"}
)
_ANSWER_CONTENT_JSON_TYPES = frozenset(
    {"INVALID_JSON", "OBJECT", "ARRAY", "STRING", "NUMBER", "BOOLEAN", "NULL"}
)
_REJECTION_STATUSES = frozenset({"HTTP_400", "HTTP_402"})
_REJECTION_ERROR_TYPES = frozenset(
    {
        "EntitlementError",
        "QuotaExceededError",
        "insufficient_quota",
        "RateLimitError",
        "invalid_request_error",
        "BadRequestError",
        "InvalidRequestError",
        "UNLISTED",
    }
)
_REJECTION_CLASSES = frozenset(
    f"{status}/{error_type}"
    for status in _REJECTION_STATUSES
    for error_type in _REJECTION_ERROR_TYPES
)

# Fixed loop/adapter stop details only. Anything else is reported as
# UNCLASSIFIED so a provider message, header or secret can never be echoed.
_DETAILS = frozenset(
    {
        "COMPLETED",
        "CITATION_CHECK_FAILED",
        "PAYLOAD_LIMIT",
        "CALL_LIMIT",
        "ROUND_LIMIT",
        "TIMEOUT",
        "MIXED_STEP",
        "EMPTY_STEP",
        "MISSING_PROTOCOL_ID",
        "INVALID_PROTOCOL_ID",
        "RESERVED_PROTOCOL_ID",
        "REPEATED_INVALID_CALL",
        "NATIVE_GUARD",
        "AUTH_UNAVAILABLE",
        "AUTH_FAILED",
        "TRANSPORT_FAILED",
        "ENTITLEMENT_DENIED",
        "RATE_LIMITED",
        "QUOTA_EXHAUSTED",
        "REQUEST_REJECTED",
        "UPSTREAM_FAILED",
        "INVALID_RESPONSE",
        "OUTPUT_TRUNCATED",
        "UNPAIRED_TOOL_RESULT",
        "AMBIGUOUS_CALL_ID",
        "INVALID_TOOL_SCHEMA",
        "INVALID_TOOL_CALL",
        "DUPLICATE_TOOL_CALL_ID",
        "UNSUPPORTED_TOOL_CALL",
        "INVALID_TOOL_ARGS",
        "INVALID_ANSWER",
        "UNSUPPORTED_CHANNEL",
        "ASSISTANT_CALL_MISMATCH",
        "INVALID_ASSISTANT_TOOL_CALL",
        "HANDOFF_SUBSET_EMPTY",
        "HANDOFF_SUBSET_UNVERIFIED",
        "HANDOFF_SCOPE_MISMATCH",
        "HANDOFF_REF_UNRESOLVED",
        "HANDOFF_SPECIALIST_TOOL_FORBIDDEN",
        "HANDOFF_SPECIALIST_EMPTY",
        "HANDOFF_SPECIALIST_REF_INVALID",
        "HANDOFF_SPECIALIST_REJECTED",
        "HANDOFF_ASSESSMENT_TOO_LARGE",
    }
)

_HANDOFF_ROLES = frozenset({"COORDINATOR", "SPECIALIST"})


def _known(value: object, allowed: frozenset[str]) -> str | None:
    """Return only a string from the closed vocabulary; never echo input."""
    if isinstance(value, str) and value in allowed:
        return str(value)
    return None


def _identifier(value: object) -> str:
    return value if isinstance(value, str) and _IDENTIFIER.fullmatch(value) else ""


def _hash(value: object) -> str:
    return value if isinstance(value, str) and _HASH.fullmatch(value) else ""


def _version(value: object) -> str:
    return value if isinstance(value, str) and _VERSION.fullmatch(value) else ""


def _count(value: object) -> int:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return 0


def _items(value: object) -> Collection[object]:
    return value if isinstance(value, (tuple, list, frozenset, set)) else ()


def _reasons(value: object) -> list[str]:
    return [
        code for item in _items(value) if (code := _known(item, _REASONS)) is not None
    ]


def _usage(value: object) -> dict[str, int]:
    if not isinstance(value, Mapping):
        return {}
    counters: dict[str, int] = {}
    for key in _USAGE_KEYS:
        raw = value.get(key)
        if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0:
            counters[key] = raw
    return counters


def _failed_exchange(value: object) -> dict[str, object] | None:
    """Project only the closed failure reason and allowlisted numeric usage."""
    if value is None:
        return None
    reason = _known(
        getattr(value, "finish_reason_class", None), _FAILED_FINISH_REASON_CLASSES
    )
    if reason is None:
        return None
    usage = dict(getattr(value, "usage", ()))
    return {"finish_reason_class": reason, "usage": _usage(usage)}


def _failed_answer_diagnostic(value: object) -> dict[str, str] | None:
    """Project only the closed answer rejection and response metadata classes."""
    if value is None:
        return None
    subtype = _known(
        getattr(value, "rejection_subtype", None), _ANSWER_REJECTION_SUBTYPES
    )
    finish_reason = _known(
        getattr(value, "finish_reason_class", None), _ANSWER_FINISH_REASON_CLASSES
    )
    content_type = _known(
        getattr(value, "content_json_type", None), _ANSWER_CONTENT_JSON_TYPES
    )
    if subtype is None or finish_reason is None or content_type is None:
        return None
    return {
        "rejection_subtype": subtype,
        "finish_reason_class": finish_reason,
        "content_json_type": content_type,
    }


def _handoff_projection(entrypoint: InvestigationEntrypoint) -> dict[str, object] | None:
    """Project the opt-in handoff of the last turn; omit it entirely otherwise.

    Every field is re-validated against identifier shapes and counts.  Claim
    and task text never enter this projection.
    """
    getter = getattr(entrypoint, "handoff_summary", None)
    turns = tuple(getattr(getattr(entrypoint, "session", None), "turns", ()) or ())
    if not callable(getter) or not turns:
        return None
    raw = getter(turns[-1])
    if not isinstance(raw, Mapping) or not raw:
        return None
    handoff_id = _identifier(raw.get("handoff_id"))
    scope = _identifier(raw.get("scope_sha256"))
    if not handoff_id or not scope:
        return None
    if _known(raw.get("from_role"), _HANDOFF_ROLES) is None or _known(
        raw.get("to_role"), _HANDOFF_ROLES
    ) is None:
        return None

    def _identifiers(value: object) -> list[str]:
        return [
            item
            for item in _items(value)
            if isinstance(item, str) and _identifier(item)
        ]

    return {
        "handoff_id": handoff_id,
        "from_role": raw["from_role"],
        "to_role": raw["to_role"],
        "scope_sha256": scope,
        "subset_call_ids": _identifiers(raw.get("subset_call_ids")),
        "ref_count": _count(raw.get("ref_count")),
        "specialist_used_citations": _identifiers(
            raw.get("specialist_used_citations")
        ),
        "specialist_fact_claim_count": _count(
            raw.get("specialist_fact_claim_count")
        ),
        "specialist_gap_count": _count(raw.get("specialist_gap_count")),
        "specialist_uncertainty_count": _count(
            raw.get("specialist_uncertainty_count")
        ),
        "merged": raw.get("merged") is True,
        "merged_citations": _identifiers(raw.get("merged_citations")),
        "merged_citation_count": _count(raw.get("merged_citation_count")),
        "specialist_steps": _count(raw.get("specialist_steps")),
        "coordinator_steps": _count(raw.get("coordinator_steps")),
    }


def build_probe_exit_result(
    *, entrypoint: InvestigationEntrypoint, trace: TraceRecord
) -> dict[str, object]:
    """Project observed turns and the in-memory proof observations."""
    config = entrypoint.config
    turns = tuple(entrypoint.session.turns)
    last = turns[-1] if turns else None
    run = getattr(last, "run", None)

    calls: list[dict[str, object]] = []
    by_call_id: dict[str, object] = {}
    for turn in turns:
        turn_run = getattr(turn, "run", None)
        delivered = _items(getattr(turn_run, "delivered_call_ids", ()))
        for paired in _items(getattr(turn_run, "paired_results", ())):
            call_id = _identifier(getattr(paired, "call_id", ""))
            if not call_id or call_id in by_call_id:
                continue
            evidence_keys = _items(getattr(paired, "evidence_keys", ()))
            calls.append(
                {
                    "call_id": call_id,
                    "protocol_call_id": _identifier(
                        getattr(paired, "protocol_call_id", "")
                    ),
                    "turn_index": _count(getattr(turn, "index", 0)),
                    "tool": {
                        "name": _identifier(getattr(paired, "tool_name", "")),
                        "round_index": _count(getattr(paired, "round_index", 0)),
                    },
                }
            )
            by_call_id[call_id] = {
                "status": _known(getattr(paired, "status", None), _TOOL_STATUSES)
                or "UNCLASSIFIED",
                "reason_codes": _reasons(getattr(paired, "reason_codes", ())),
                "envelope_sha256": _identifier(getattr(paired, "envelope_sha256", "")),
                "evidence_key_count": len(evidence_keys),
                "source_calls": _count(getattr(paired, "source_calls", 0)),
                "payload_bytes": _count(getattr(paired, "payload_bytes", 0)),
                "delivered": call_id in delivered,
                "gated_in": getattr(paired, "gated_in", False) is True,
            }

    raw_stop = getattr(run, "stop", None)
    stop_value = getattr(raw_stop, "value", raw_stop)
    steps = sum(_count(getattr(turn.run, "rounds", 0)) for turn in turns)
    answer = getattr(run, "answer", None)
    claims_method = getattr(answer, "claims", None)
    published = answer is not None and callable(claims_method)
    claims = claims_method() if callable(claims_method) else ()
    gaps = getattr(answer, "gaps", ())
    check = getattr(run, "citation_check", None)
    grants = getattr(check, "grants", {})
    grant_ids = (
        sorted(_identifier(key) for key in grants if _identifier(key))
        if isinstance(grants, Mapping)
        else []
    )

    return {
        "schema_version": PROBE_RESULT_SCHEMA,
        "result_kind": "ALLOWLISTED_IN_NOTEBOOK_SUMMARY",
        # A terminated SUCCESS run only says the notebook did not crash.
        "job_success_meaning": "NOTEBOOK_COMPLETED_ONLY_NOT_TOOL_OR_MODEL_PROOF",
        "probe_executed": bool(turns),
        "run_id": _identifier(config.run_id),
        "scope_sha256": _hash(config.scope.scope_sha256),
        "stop": {
            "status": _known(stop_value, _STOPS)
            or ("PROBE_NOT_RUN" if run is None else "UNCLASSIFIED"),
            "detail": _known(getattr(run, "detail", ""), _DETAILS)
            or ("" if run is None else "UNCLASSIFIED"),
            "reason_codes": _reasons(getattr(run, "reason_codes", ())),
            "turn_index": _count(getattr(last, "index", 0)),
        },
        "provider": {
            "adapter_config_id": _identifier(config.model_adapter_config_id),
            # A completed model step, not a claim about auth, egress or quota.
            "steps_completed": steps,
            "response_observed": steps > 0,
            "usage": _usage(getattr(entrypoint, "usage", {})),
            "failed_exchange": _failed_exchange(getattr(run, "failed_exchange", None)),
            # Only a closed adapter class; no raw provider error or header.
            "rejection_class": _known(
                getattr(run, "provider_diagnostic", ""), _REJECTION_CLASSES
            )
            or "",
            "answer_validation": _failed_answer_diagnostic(
                getattr(run, "answer_diagnostic", None)
            ),
        },
        "tool": {"calls": calls},
        "result": {"by_call_id": by_call_id},
        "answer": {
            "published": published,
            "claim_count": len(_items(claims)),
            "gap_count": len(_items(gaps)),
            "citation_passed": getattr(check, "passed", False) is True,
            "granted_citations": grant_ids,
        },
        "proof": build_proof_projection(getattr(entrypoint, "proof_tracker", None)),
        # Present only when the opt-in handoff actually ran on the last turn.
        "handoff": _handoff_projection(entrypoint) or {},
        "trace": {
            "run_id": _identifier(getattr(trace, "run_id", "")),
            "turn_count": len(_items(getattr(trace, "turns", ()))),
            "dropped_field_count": _count(getattr(trace, "dropped_field_count", 0)),
            "state": (
                "PROJECTED_ONLY_EXPORT_DISABLED"
                if config.export_permit() is None
                else "PROJECTED_ONLY_EXPORT_PERMIT_PRESENT"
            ),
        },
    }
