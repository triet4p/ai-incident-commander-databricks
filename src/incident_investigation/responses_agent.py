"""MLflow ``ResponsesAgent`` front end for the reviewed investigation core.

This is a *thin client adapter*, not a second orchestration.  One request is
validated at the trust boundary, then handed to the single
:class:`~incident_investigation.notebook_entrypoint.InvestigationEntrypoint`
session.  The runtime owns scope, policy, tool schemas, call ids, citations and
the model route.  Caller-supplied roles, tool items, context and custom inputs
cannot grant permission, change a scope or inject evidence.

MLflow is an optional import here so the rest of the package and its tests run
without it.  Construction fails closed with ``MLFLOW_UNAVAILABLE`` when the
official classes cannot be imported.  Built-in MLflow tracing is deliberately
**not** switched on: no trace sink has been approved, and the T10 body-free
projection is the only trace surface prepared by this task.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any

from .citation_gate import FinalAnswer
from .notebook_entrypoint import EntrypointSummary, InvestigationEntrypoint
from .safe_trace import TraceRecord

try:
    from mlflow.pyfunc import ResponsesAgent as _MlflowResponsesAgent
    from mlflow.types.responses import (
        ResponsesAgentRequest,
        ResponsesAgentResponse,
        ResponsesAgentStreamEvent,
    )

    MLFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised only on a bare environment
    _MlflowResponsesAgent = object  # type: ignore[assignment,misc]
    ResponsesAgentRequest = None  # type: ignore[assignment,misc]
    ResponsesAgentResponse = None  # type: ignore[assignment,misc]
    ResponsesAgentStreamEvent = None  # type: ignore[assignment,misc]
    MLFLOW_AVAILABLE = False


class ResponsesAgentRejected(ValueError):
    """Fixed rejection code; no rejected caller value is copied into it."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


_ANSWER_SECTIONS = (
    ("observed", "Observed"),
    ("timeline", "Timeline"),
    ("hypotheses", "Hypotheses"),
    ("gaps", "Gaps"),
    ("next_reads", "Next reads"),
)
_UNTRUSTED_REQUEST_FIELDS = ("metadata", "user", "context", "custom_inputs")


def _render_answer(answer: FinalAnswer | None) -> str:
    """Render only gated answer text; every fact already passed the gate."""
    if answer is None:
        return "No answer was published for this turn."
    parts: list[str] = []
    for attribute, heading in _ANSWER_SECTIONS:
        claims = getattr(answer, attribute)
        if not claims:
            continue
        lines = [f"{heading}:"]
        for claim in claims:
            suffix = f" [{', '.join(claim.citations)}]" if claim.citations else ""
            lines.append(f"- {claim.text}{suffix}")
        parts.append("\n".join(lines))
    return "\n\n".join(parts) if parts else "No answer was published for this turn."


def _disable_tracing_for_non_export(entrypoint: InvestigationEntrypoint) -> None:
    """Enforce the capture configuration before any auto-traced method runs.

    MLflow 3.18's ``ResponsesAgent.__init_subclass__`` wraps every subclass
    ``predict``/``predict_stream`` with ``mlflow.trace`` at class creation.
    With no approved sink that would export raw request inputs to the default
    experiment, bypassing the T10 projection.  The runtime therefore disables
    tracing at construction and at every call; the T10 projection is the only
    capture surface until a reviewed sink exists.
    """
    if not MLFLOW_AVAILABLE or entrypoint.config.export_permit() is not None:
        return
    import mlflow

    mlflow.tracing.disable()


class InvestigationResponsesAgent(_MlflowResponsesAgent):  # type: ignore[misc]
    """Expose one investigation session through the official MLflow contract."""

    def __init__(self, *, entrypoint: InvestigationEntrypoint) -> None:
        if not MLFLOW_AVAILABLE:
            raise ResponsesAgentRejected("MLFLOW_UNAVAILABLE")
        super().__init__()
        self._entrypoint = entrypoint
        _disable_tracing_for_non_export(entrypoint)

    @property
    def entrypoint(self) -> InvestigationEntrypoint:
        return self._entrypoint

    def _coerce_request(self, request: object) -> Any:
        """Accept the real request object or a schema-matching mapping."""
        if isinstance(request, Mapping):
            try:
                return ResponsesAgentRequest.model_validate(dict(request))
            except Exception:  # noqa: BLE001 - do not echo caller values
                raise ResponsesAgentRejected("INVALID_REQUEST") from None
        if isinstance(request, ResponsesAgentRequest):
            return request
        raise ResponsesAgentRejected("INVALID_REQUEST")

    def _question(self, request: Any, *, allow_stream: bool = False) -> str:
        """Take one user question; reject every other caller-controlled item."""
        if request.tools or request.tool_choice is not None:
            raise ResponsesAgentRejected("CALLER_TOOL_REJECTED")
        if request.stream and not allow_stream:
            # The streaming interface accepts the flag but still emits only a
            # single terminal event; it does not start token-level streaming.
            raise ResponsesAgentRejected("CALLER_STREAM_REJECTED")
        for name in _UNTRUSTED_REQUEST_FIELDS:
            if getattr(request, name, None):
                raise ResponsesAgentRejected("CALLER_CONTEXT_REJECTED")

        questions: list[str] = []
        for item in request.input:
            item_type = getattr(item, "type", None)
            if item_type != "message" or getattr(item, "role", None) != "user":
                # Includes system/developer/assistant messages and function
                # call/result items: all of them are caller-supplied data.
                raise ResponsesAgentRejected("UNSUPPORTED_INPUT_ITEM")
            content = getattr(item, "content", None)
            if not isinstance(content, str) or not content.strip():
                raise ResponsesAgentRejected("INVALID_USER_CONTENT")
            questions.append(content)
        if len(questions) != 1:
            raise ResponsesAgentRejected("INVALID_TURN_SHAPE")
        return questions[0]

    def _output_items(self, turn: object) -> list[dict[str, Any]]:
        answer = getattr(turn.run, "answer", None)
        item = self.create_text_output_item(
            text=_render_answer(answer), id=f"msg_{getattr(turn, 'index', 0) + 1}"
        )
        return [item]

    def _custom_outputs(self, summary: EntrypointSummary) -> dict[str, object]:
        """Body-free metadata: ids and counts only, never evidence or claims."""
        return {
            "contract_version": "investigation-contract-v1",
            "stop": summary.stop,
            "reason_codes": list(summary.reason_codes),
            "scope_sha256": summary.scope_sha256,
            "citation_passed": summary.citation_passed,
            "granted_citations": list(summary.granted_citations),
            "gap_count": summary.gap_count,
            "claim_count": summary.claim_count,
            "call_ids": list(summary.call_ids),
            "protocol_call_ids": list(summary.protocol_call_ids),
            "rounds": summary.rounds,
            "calls": summary.calls,
            "trace_state": summary.trace_state,
            "usage": dict(sorted(summary.usage.items())),
        }

    def _respond(self, question: str) -> Any:
        if self._entrypoint.session.turns:
            turn = self._entrypoint.follow_up(question)
        else:
            turn = self._entrypoint.ask(question)
        summary = self._entrypoint.summary(turn)
        return ResponsesAgentResponse(
            output=self._output_items(turn),
            custom_outputs=self._custom_outputs(summary),
        )

    def predict(self, request: object) -> Any:
        """Run one turn through the reviewed core and return a complete response."""
        _disable_tracing_for_non_export(self._entrypoint)
        parsed = self._coerce_request(request)
        return self._respond(self._question(parsed))

    def predict_stream(self, request: object) -> Iterator[Any]:
        """Emit one standard terminal event; no token-level streaming exists.

        ``stream: true`` is accepted here so a client using the streaming channel
        still receives the same gated answer through the official event shape.
        No partial text or tool chunk is produced or claimed.  The body stays a
        generator because MLflow requires that shape for stream events.
        """
        _disable_tracing_for_non_export(self._entrypoint)
        parsed = self._coerce_request(request)
        response = self._respond(self._question(parsed, allow_stream=True))
        for item in response.output:
            yield ResponsesAgentStreamEvent(type="response.output_item.done", item=item)

    def project_trace(self) -> TraceRecord:
        """Project the body-free T10 record; export remains disabled by default."""
        return self._entrypoint.project_trace()

    @staticmethod
    def caller_summary(response: object) -> dict[str, object]:
        """Show only allowed metadata from a response; no raw output text."""
        custom = getattr(response, "custom_outputs", None)
        if not isinstance(custom, Mapping):
            raise ResponsesAgentRejected("INVALID_RESPONSE")
        allowed = {
            "stop",
            "reason_codes",
            "citation_passed",
            "scope_sha256",
            "granted_citations",
            "gap_count",
            "claim_count",
            "call_ids",
            "protocol_call_ids",
            "rounds",
            "calls",
            "trace_state",
            "usage",
        }
        return {key: value for key, value in custom.items() if key in allowed}
