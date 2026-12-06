"""OpenCode Go adapter that plugs one model protocol into the read-only loop.

Only this module may make a model HTTP request.  It implements the synchronous
:class:`~incident_investigation.tool_loop.ModelStep` boundary owned by the
runtime loop: a call returns proposed read-tool calls or a final answer; it
never returns a tool result, a policy message, a scope or a budget.

Documented protocol facts used here (verified against primary docs, not
inferred from an SDK):

- Go base URL ``https://opencode.ai/inference/go`` plus the OpenAI Chat
  Completions path ``/openai/v1/chat/completions``.
- The API ``model`` field takes the model ID (``kimi-k3`` in the documented
  example).  ``opencode-go/<id>`` is OpenCode *configuration* syntax, not an
  API model value; it must not be sent in this payload.
- Authentication is ``Authorization: Bearer <key>``; Go also requires a stable
  ``x-opencode-session: ses_...`` on each conversational request and asks
  clients to identify themselves with their own user agent.
- Decision and embedding endpoints do not need a session header and are not
  used by this adapter.

The secret value is obtained from an injected resolver at call time.  The
adapter never reads ``.env``, never stores the resolved value in a field or an
exception, and emits no logs.  Failed requests become fixed labels; a provider
message, request body, header or credential never leaves this module as text.

Streaming is deliberately not implemented: the request has no ``stream`` key,
so partial tool-call chunks cannot be mistaken for complete calls.
"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol

from synthetic_incidents.serialization import canonical_json

from .citation_gate import Claim, FinalAnswer
from .dispatcher import ProposedToolCall
from .runtime_policy import Channel
from .tool_loop import ModelRequest, ModelStepFailed, ModelStepResult

GO_CHAT_COMPLETIONS_URL = "https://opencode.ai/inference/go/openai/v1/chat/completions"
DEFAULT_MODEL = "kimi-k3"
DEFAULT_USER_AGENT = "ai-incident-commander/1.0"
DEFAULT_MAX_OUTPUT_TOKENS = 1024
DEFAULT_TIMEOUT_S = 20.0
MAX_RESPONSE_BYTES = 1_048_576
SESSION_ID_PATTERN = re.compile(r"ses_[A-Za-z0-9_-]{1,127}\Z")

_ANSWER_SECTIONS = ("observed", "timeline", "hypotheses", "gaps", "next_reads")
_QUOTA_ERROR_TYPES = frozenset({"QuotaExceededError", "insufficient_quota"})
_ENTITLEMENT_ERROR_TYPES = frozenset({"EntitlementError"})
_RATE_ERROR_TYPES = frozenset({"RateLimitError"})

# Only these provider counters are ever observed.  Cost/allowance fields are
# deliberately ignored: a probe may report what the route returned, but this
# project does not claim or enforce a spend ceiling from an observed number.
_OBSERVED_USAGE_KEYS = (
    ("prompt_tokens", "input_tokens"),
    ("completion_tokens", "output_tokens"),
    ("total_tokens", "total_tokens"),
)


class UsageObserver(Protocol):
    """Runtime-owned sink for allowlisted numeric counters from one response."""

    def __call__(self, counts: Mapping[str, int]) -> None: ...


class SecretResolver(Protocol):
    """Runtime-owned lookup; the adapter chooses when, never where, it resolves."""

    def __call__(self) -> str: ...


@dataclass(frozen=True)
class TransportResponse:
    """Status and parsed JSON only; provider body text is discarded."""

    status_code: int
    body: Mapping[str, object] = field(default_factory=dict)
    failed: bool = False


class Transport(Protocol):
    """Bounded HTTP boundary so tests can replace the network deterministically."""

    def post(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, object],
        timeout_s: float,
    ) -> TransportResponse: ...


def _json_object(raw: bytes) -> dict[str, object]:
    """Parse a bounded response without keeping any raw body text."""
    try:
        value = json.loads(raw[:MAX_RESPONSE_BYTES].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


class UrllibTransport:
    """Standard-library HTTP transport; no third-party SDK is required."""

    def post(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, object],
        timeout_s: float,
    ) -> TransportResponse:
        data = canonical_json(payload).encode("utf-8")
        request = urllib.request.Request(
            url, data=data, headers=dict(headers), method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout_s) as response:
                return TransportResponse(
                    status_code=int(response.status),
                    body=_json_object(response.read(MAX_RESPONSE_BYTES + 1)),
                )
        except urllib.error.HTTPError as error:
            # Only status and a closed error type are used below; the raw body
            # is dropped here so a provider message cannot reach a log later.
            return TransportResponse(
                status_code=int(error.code),
                body=_json_object(error.read(MAX_RESPONSE_BYTES)),
            )
        except (urllib.error.URLError, TimeoutError, OSError):
            return TransportResponse(status_code=0, failed=True)


@dataclass(frozen=True)
class OpenCodeGoChatAdapter:
    """Map one Chat Completions exchange to one ``ModelStep`` call.

    Construct one adapter per investigation session and reuse it: the session
    header must stay stable across the rounds of that conversation.  The
    credential resolver must be supplied by the runtime (for example a notebook
    resolver over a Databricks secret reference or a secret-backed environment
    variable); a missing or empty value stops before any request is sent.
    """

    credential: SecretResolver | None = field(default=None, repr=False, compare=False)
    transport: Transport = field(default_factory=UrllibTransport)
    model: str = DEFAULT_MODEL
    session_id: str = field(
        default_factory=lambda: "ses_" + uuid.uuid4().hex, repr=False
    )
    usage_observer: UsageObserver | None = field(
        default=None, repr=False, compare=False
    )
    max_output_tokens: int = DEFAULT_MAX_OUTPUT_TOKENS
    timeout_s: float = DEFAULT_TIMEOUT_S
    user_agent: str = DEFAULT_USER_AGENT

    def __post_init__(self) -> None:
        if not isinstance(self.model, str) or not self.model.strip():
            raise ValueError("model id must be a non-empty string")
        if (
            self.session_id == "ses_"
            or SESSION_ID_PATTERN.fullmatch(self.session_id) is None
        ):
            raise ValueError("session id must match ses_<stable-id>")
        if self.max_output_tokens < 1:
            raise ValueError("max_output_tokens must be positive")
        if self.timeout_s <= 0:
            raise ValueError("timeout must be positive")

    def next_step(self, request: ModelRequest) -> ModelStepResult:
        """Run one non-streaming Chat Completions exchange for this loop round."""
        credential = self._resolve_credential()
        headers = {
            "Authorization": f"Bearer {credential}",
            "Content-Type": "application/json",
            "x-opencode-session": self.session_id,
            "User-Agent": self.user_agent,
        }
        payload: dict[str, object] = {
            "model": self.model,
            "messages": _render_messages(request),
            "tools": _function_tools(request.tool_schemas),
            "tool_choice": "auto",
            "max_tokens": self.max_output_tokens,
        }
        try:
            response = self.transport.post(
                url=GO_CHAT_COMPLETIONS_URL,
                headers=headers,
                payload=payload,
                timeout_s=min(self.timeout_s, request.budget.wall_clock_timeout_s),
            )
        except Exception:  # noqa: BLE001 - fixed-label transport boundary
            # A transport failure may quote a host, header or body.  Replace it
            # with one fixed label instead of chaining the raw exception.
            raise ModelStepFailed("TRANSPORT_FAILED") from None
        step = _step_from_response(response)
        # Observation happens only after a valid response.  The observer gets
        # numbers, never the body, headers or the resolved credential.
        _observe_usage(response.body, self.usage_observer)
        return step

    def _resolve_credential(self) -> str:
        # A resolver can fail in ways that name the credential or the host.
        # Catch broadly here, but deliberately do not chain or log the cause.
        if self.credential is None:
            raise ModelStepFailed("AUTH_UNAVAILABLE")
        try:
            value = self.credential()
        except Exception:  # noqa: BLE001 - resolver errors may quote the secret
            raise ModelStepFailed("AUTH_UNAVAILABLE") from None
        if not isinstance(value, str) or not value.strip():
            raise ModelStepFailed("AUTH_UNAVAILABLE")
        return value.strip()


def _render_messages(request: ModelRequest) -> list[dict[str, str]]:
    """Project runtime channels, never message text, onto protocol roles."""
    protocol_by_call = _protocol_ids(request.paired_results)
    rendered: list[dict[str, str]] = []
    for message in request.messages:
        if message.channel is Channel.POLICY:
            rendered.append({"role": "system", "content": message.content})
        elif message.channel is Channel.USER:
            rendered.append({"role": "user", "content": message.content})
        elif message.channel is Channel.TOOL:
            if message.call_id is None:
                raise ModelStepFailed("UNPAIRED_TOOL_RESULT")
            protocol_id = protocol_by_call.get(message.call_id)
            if protocol_id is None:
                raise ModelStepFailed("UNPAIRED_TOOL_RESULT")
            rendered.append(
                {
                    "role": "tool",
                    "tool_call_id": protocol_id,
                    "content": message.content,
                }
            )
        else:
            raise ModelStepFailed("UNSUPPORTED_CHANNEL")
    return rendered


def _protocol_ids(paired: Sequence[object]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for item in paired:
        call_id = getattr(item, "call_id", None)
        protocol_id = getattr(item, "protocol_call_id", None)
        if not isinstance(call_id, str) or not isinstance(protocol_id, str):
            raise ModelStepFailed("UNPAIRED_TOOL_RESULT")
        previous = mapping.get(call_id)
        if previous is not None and previous != protocol_id:
            raise ModelStepFailed("AMBIGUOUS_CALL_ID")
        mapping[call_id] = protocol_id
    return mapping


def _function_tools(schemas: Mapping[str, object]) -> list[dict[str, object]]:
    """Translate the closed runtime registry into Chat Completions functions."""
    tools: list[dict[str, object]] = []
    for name in sorted(schemas):
        schema = schemas[name]
        if not isinstance(schema, Mapping) or schema.get("name") != name:
            raise ModelStepFailed("INVALID_TOOL_SCHEMA")
        description = schema.get("description")
        arguments = schema.get("arguments")
        if not isinstance(description, str) or not isinstance(arguments, Mapping):
            raise ModelStepFailed("INVALID_TOOL_SCHEMA")
        properties: dict[str, object] = {}
        required: list[str] = []
        for argument, rule in sorted(arguments.items()):
            if not isinstance(argument, str) or not isinstance(rule, Mapping):
                raise ModelStepFailed("INVALID_TOOL_SCHEMA")
            properties[argument] = _property_schema(rule)
            if rule.get("required") is True:
                required.append(argument)
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": description,
                    "parameters": {
                        "type": "object",
                        "properties": properties,
                        "required": required,
                        "additionalProperties": False,
                    },
                },
            }
        )
    return tools


def _property_schema(rule: Mapping[str, object]) -> dict[str, object]:
    kind = rule.get("type")
    if kind == "string":
        return {"type": "string"}
    if kind == "string_or_null":
        return {"anyOf": [{"type": "string"}, {"type": "null"}]}
    if kind == "integer":
        schema: dict[str, object] = {"type": "integer"}
        for key in ("minimum", "maximum"):
            value = rule.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                schema[key] = value
        return schema
    if kind in ("enum_array", "string_array"):
        item: dict[str, object] = {"type": "string"}
        allowed = rule.get("allowed")
        if (
            kind == "enum_array"
            and isinstance(allowed, (list, tuple))
            and all(isinstance(entry, str) for entry in allowed)
        ):
            item["enum"] = sorted(allowed)
        schema = {"type": "array", "items": item}
        ceiling = rule.get("item_maximum")
        if isinstance(ceiling, int) and not isinstance(ceiling, bool):
            schema["maxItems"] = ceiling
        return schema
    raise ModelStepFailed("INVALID_TOOL_SCHEMA")


def _step_from_response(response: TransportResponse) -> ModelStepResult:
    """Map status and one complete message; all raw error text is discarded."""
    if response.failed:
        raise ModelStepFailed("TRANSPORT_FAILED")
    status = response.status_code
    if status == 401:
        raise ModelStepFailed("AUTH_FAILED")
    if status == 403:
        raise ModelStepFailed("ENTITLEMENT_DENIED")
    if status == 429:
        raise ModelStepFailed("RATE_LIMITED")
    if status in (400, 402):
        error_type = _error_type(response.body)
        if error_type in _ENTITLEMENT_ERROR_TYPES:
            raise ModelStepFailed("ENTITLEMENT_DENIED")
        if error_type in _QUOTA_ERROR_TYPES:
            raise ModelStepFailed("QUOTA_EXHAUSTED")
        if error_type in _RATE_ERROR_TYPES:
            raise ModelStepFailed("RATE_LIMITED")
        raise ModelStepFailed("REQUEST_REJECTED")
    if status != 200:
        raise ModelStepFailed("UPSTREAM_FAILED")

    choices = response.body.get("choices")
    if (
        not isinstance(choices, list)
        or not choices
        or not isinstance(choices[0], Mapping)
    ):
        raise ModelStepFailed("INVALID_RESPONSE")
    choice = choices[0]
    if choice.get("finish_reason") == "length":
        raise ModelStepFailed("OUTPUT_TRUNCATED")
    message = choice.get("message")
    if not isinstance(message, Mapping):
        raise ModelStepFailed("INVALID_RESPONSE")

    tool_calls = message.get("tool_calls")
    if isinstance(tool_calls, list) and tool_calls:
        return ModelStepResult(tool_calls=_proposals(tool_calls))
    if tool_calls is not None and not isinstance(tool_calls, list):
        raise ModelStepFailed("INVALID_RESPONSE")

    content = message.get("content")
    if not isinstance(content, str):
        raise ModelStepFailed("INVALID_RESPONSE")
    return ModelStepResult(answer=_answer(content))


def _observe_usage(body: Mapping[str, object], observer: UsageObserver | None) -> None:
    """Copy only non-negative integer counters to a runtime-owned observer.

    An observer is add-on instrumentation, not part of the frozen model step
    contract.  If it fails nothing is retried and no raw cause is propagated:
    usage simply stays unobserved, which is the honest default.
    """
    if observer is None:
        return
    usage = body.get("usage")
    if not isinstance(usage, Mapping):
        return
    counts: dict[str, int] = {}
    for source, target in _OBSERVED_USAGE_KEYS:
        value = usage.get(source)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            counts[target] = value
    if not counts:
        return
    try:
        observer(counts)
    except Exception:  # noqa: BLE001 - observer errors must not leak raw data
        return


def _error_type(body: Mapping[str, object]) -> str:
    """Read only a fixed error-type label; never copy a provider message."""
    error = body.get("error")
    if not isinstance(error, Mapping):
        return ""
    value = error.get("type")
    return value if isinstance(value, str) else ""


def _proposals(tool_calls: Sequence[object]) -> tuple[ProposedToolCall, ...]:
    proposals: list[ProposedToolCall] = []
    seen: set[str] = set()
    for call in tool_calls:
        if not isinstance(call, Mapping):
            raise ModelStepFailed("INVALID_TOOL_CALL")
        call_id = call.get("id")
        if not isinstance(call_id, str) or not call_id.strip():
            raise ModelStepFailed("INVALID_TOOL_CALL")
        if call_id in seen:
            raise ModelStepFailed("DUPLICATE_TOOL_CALL_ID")
        seen.add(call_id)
        if call.get("type") not in ("function", None):
            raise ModelStepFailed("UNSUPPORTED_TOOL_CALL")
        function = call.get("function")
        if not isinstance(function, Mapping):
            raise ModelStepFailed("INVALID_TOOL_CALL")
        name = function.get("name")
        raw_arguments = function.get("arguments")
        if not isinstance(name, str) or not name.strip():
            raise ModelStepFailed("INVALID_TOOL_CALL")
        if not isinstance(raw_arguments, str):
            raise ModelStepFailed("INVALID_TOOL_ARGS")
        try:
            arguments = json.loads(raw_arguments)
        except json.JSONDecodeError:
            raise ModelStepFailed("INVALID_TOOL_ARGS") from None
        if not isinstance(arguments, dict):
            raise ModelStepFailed("INVALID_TOOL_ARGS")
        # The protocol id is passed through untouched; the runtime loop alone
        # validates its shape and binds it to its own opaque call id.
        proposals.append(
            ProposedToolCall(
                tool_name=name,
                arguments=arguments,
                proposal_id=call_id,
            )
        )
    return tuple(proposals)


def _answer(content: str) -> FinalAnswer:
    try:
        payload = json.loads(content)
    except json.JSONDecodeError:
        raise ModelStepFailed("INVALID_ANSWER") from None
    if not isinstance(payload, dict):
        raise ModelStepFailed("INVALID_ANSWER")
    sections: dict[str, tuple[Claim, ...]] = {}
    for section in _ANSWER_SECTIONS:
        raw = payload.get(section, [])
        if raw is None:
            raw = []
        if not isinstance(raw, list):
            raise ModelStepFailed("INVALID_ANSWER")
        claims: list[Claim] = []
        for item in raw:
            if not isinstance(item, Mapping):
                raise ModelStepFailed("INVALID_ANSWER")
            text = item.get("text")
            citations = item.get("citations", [])
            scope = item.get("scope_sha256")
            if (
                not isinstance(text, str)
                or not text.strip()
                or not isinstance(citations, list)
                or not all(isinstance(value, str) for value in citations)
                or (scope is not None and not isinstance(scope, str))
            ):
                raise ModelStepFailed("INVALID_ANSWER")
            claims.append(
                Claim(text=text, citations=tuple(citations), scope_sha256=scope)
            )
        sections[section] = tuple(claims)
    return FinalAnswer(**sections)
