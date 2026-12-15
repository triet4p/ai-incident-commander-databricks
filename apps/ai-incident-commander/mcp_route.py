"""Managed MCP client route to the pinned Gold timeline function.

This is a *client* of Databricks' managed Unity Catalog functions MCP
endpoint. The server-side DDL already fixes incident, environment, service,
evidence type, batch, cutoff and window; this module only forwards the two
closed v2 arguments after validating them against the same pins. No SQL, URL,
table name, cursor or scope field crosses this boundary, and a rejected input
never produces a source reference or a citation.

Tool discovery and invocation use the documented ``from_uc_function``
constructor, so the MCP connection is built from the pinned catalog/schema/
function rather than from caller input. All observed identifiers use hard
run/call/reference IDs; timestamps are metadata only and are never used to
join output to a trace event.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

CATALOG = "ai_incident_commander"
SCHEMA = "gold_layer"
FUNCTION_NAME = "read_incident_timeline_v2"
FUNCTION_FQN = f"{CATALOG}.{SCHEMA}.{FUNCTION_NAME}"
MCP_CONNECTION_NAME = "gold-timeline-v2"
EXECUTION_MODE = "DEFINER"
MCP_FUNCTION_ENV = "APP_MCP_FUNCTION_ID"
MCP_EXECUTION_MODE_ENV = "APP_MCP_EXECUTION_MODE"

# Dedicated negative-probe principal: a pre-existing service principal that
# has catalog/schema access but lacks EXECUTE on the pinned function. Only
# its client ID (an identifier, not a credential) is pinned here; the OAuth
# secret reaches the app only through the app secret resource. The denied
# entry point never falls back to the app principal when it is missing.
DENIED_PRINCIPAL_CLIENT_ID = "00ecf46a-dd0e-4716-a8a4-efa6ec92b62d"
DENIED_PRINCIPAL_SECRET_ENV = "MCP_DENIED_PRINCIPAL_SECRET"
PERMISSION_DENIED_TOKEN = "PERMISSION_DENIED"

# Databricks Apps injects DATABRICKS_HOST as a bare hostname while the SDK
# accepts both forms. Only a hostname made of these characters is allowed to
# enter the pinned MCP URL; a scheme, path, userinfo, port or query would be an
# injection surface, so it is rejected before any URL is built.
_HOSTNAME_RE = re.compile(r"^[A-Za-z0-9.-]+$")

# The only two arguments accepted by the pinned v2 function. A missing value
# is allowed because the function supplies the same pinned default itself.
CLOSED_ARGUMENTS = {
    "p_evidence_type": "ALERT_EVENT",
    "p_service_id": "checkout-api",
}

# Read-only slice asserted both before the call (configuration) and after it
# (returned row). Values mirror the deployed function contract, not a local
# dataset. A caller cannot widen or move any of them.
PINNED_SLICE = {
    "incident_id": "incident-b516f1abb361d29196c56f57",
    "environment_id": "synthetic-production",
    "diagnostic_cutoff_utc": "2030-04-15T14:20:00Z",
    "source_batch_id": "batch-aeed29fa8bfe485b047bf8c8",
    "evidence_type": "ALERT_EVENT",
    "service_id": "checkout-api",
    "event_time_start_utc": "2030-04-15T13:45:00Z",
    "event_time_end_exclusive_utc": "2030-04-15T14:30:00Z",
    "row_limit": 1,
}

# Fields published from a successful row. The observation text and every
# measurement remain out of the response: only identifiers and hashes are
# needed to trace a reference back to the Gold slice.
_PUBLISHED_FIELDS = (
    "incident_id",
    "evidence_type",
    "evidence_id",
    "source_version",
    "environment_id",
    "service_id",
    "source_batch_id",
    "source_record_id",
    "payload_sha256",
    "business_sha256",
    "contract_version",
    "generator_version",
    "diagnostic_cutoff_utc",
    "source_available_at_utc",
)


class RouteRejected(ValueError):
    """A closed reason for a rejected probe; never carries caller content."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _utc(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _digest(value: Mapping[str, object]) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _pinned_host(env: Mapping[str, str]) -> str:
    """Return the validated runtime hostname from the pinned host env."""
    raw = (env.get("DATABRICKS_HOST") or "").strip()
    if not raw:
        raise RouteRejected("HOST_PIN_MISSING")
    if "://" in raw or raw.lower().startswith(("http:", "ftp:", "//")):
        if not raw.lower().startswith("https://"):
            raise RouteRejected("HOST_SCHEME_REJECTED")
        raw = raw[len("https://") :]
    host = raw.rstrip("/")
    if (
        not host
        or host.startswith(".")
        or host.endswith(".")
        or _HOSTNAME_RE.fullmatch(host) is None
    ):
        raise RouteRejected("HOST_PIN_MISSING")
    return host


def expected_server_url(env: Mapping[str, str]) -> str:
    """Build the one allowed MCP URL from pinned parts and the runtime host."""
    path = "/".join((CATALOG, SCHEMA, FUNCTION_NAME))
    return f"https://{_pinned_host(env)}/api/2.0/mcp/functions/{path}"


# Approved-case allowlist, supplied by deployment configuration and never by
# a caller. A request may name a case only by ``case_id``; the whole pin
# tuple then comes from this configuration and is re-enforced on the
# returned row. This candidate approves exactly one tuple: the locked
# holdout case the v2 function serves. Missing/malformed config, any other
# tuple (including the former dev case) and any non-holdout split fail
# closed before model/tool work, so no route can fall back to another slice.
CASE_ALLOWLIST_ENV = "APP_CASE_ALLOWLIST_JSON"
APPROVED_CASE_SPLITS = ("holdout",)
_CASE_PIN_REQUIRED = frozenset(
    {
        "case_id",
        "split",
        "incident_id",
        "environment_id",
        "service_id",
        "evidence_type",
        "batch_id",
        "diagnostic_cutoff_utc",
        "window_start_utc",
        "window_end_utc",
    }
)
_CASE_PIN_FIELDS = _CASE_PIN_REQUIRED | {"default"}
_CASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _expected_case_pin() -> dict[str, object]:
    """The only allowlist entry this candidate serves: the v2 holdout case."""
    return {
        "case_id": PINNED_SLICE["incident_id"],
        "split": "holdout",
        "incident_id": PINNED_SLICE["incident_id"],
        "environment_id": PINNED_SLICE["environment_id"],
        "service_id": PINNED_SLICE["service_id"],
        "evidence_type": PINNED_SLICE["evidence_type"],
        "batch_id": PINNED_SLICE["source_batch_id"],
        "diagnostic_cutoff_utc": PINNED_SLICE["diagnostic_cutoff_utc"],
        "window_start_utc": PINNED_SLICE["event_time_start_utc"],
        "window_end_utc": PINNED_SLICE["event_time_end_exclusive_utc"],
        "default": True,
    }


def _pin_slice(case_pin: Mapping[str, object]) -> dict[str, object]:
    """Render a case pin in the slice shape the row validation expects."""
    required = {
        "incident_id": case_pin.get("incident_id"),
        "environment_id": case_pin.get("environment_id"),
        "diagnostic_cutoff_utc": case_pin.get("diagnostic_cutoff_utc"),
        "source_batch_id": case_pin.get("batch_id"),
        "evidence_type": case_pin.get("evidence_type"),
        "service_id": case_pin.get("service_id"),
        "event_time_start_utc": case_pin.get("window_start_utc"),
        "event_time_end_exclusive_utc": case_pin.get("window_end_utc"),
    }
    if any(not isinstance(value, str) or not value for value in required.values()):
        raise RouteRejected("CASE_PIN_MISMATCH")
    return {**required, "row_limit": 1}


def case_allowlist(env: Mapping[str, str]) -> list[dict[str, object]]:
    """Parse and validate the configured case allowlist; fail closed.

    Every entry must carry the full closed pin tuple with exactly one
    ``default`` entry, unique case ids, an approved split and a coherent
    window. ``case_id`` is the incident id, mirroring the producer schema,
    so a config entry that disagrees with itself is invalid.
    """
    raw = env.get(CASE_ALLOWLIST_ENV)
    if raw is None or raw == "":
        raise RouteRejected("CASE_CONFIG_INVALID")
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError) as error:
        raise RouteRejected("CASE_CONFIG_INVALID") from error
    if not isinstance(parsed, list) or not parsed:
        raise RouteRejected("CASE_CONFIG_INVALID")
    entries: list[dict[str, object]] = []
    defaults = 0
    seen: set[str] = set()
    for item in parsed:
        if not isinstance(item, Mapping):
            raise RouteRejected("CASE_CONFIG_INVALID")
        if set(item) - _CASE_PIN_FIELDS or not _CASE_PIN_REQUIRED <= set(item):
            raise RouteRejected("CASE_CONFIG_INVALID")
        entry = dict(item)
        for field in _CASE_PIN_REQUIRED:
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise RouteRejected("CASE_CONFIG_INVALID")
        if entry["split"] not in APPROVED_CASE_SPLITS:
            raise RouteRejected("CASE_CONFIG_INVALID")
        if not _CASE_ID_RE.fullmatch(str(entry["case_id"])):
            raise RouteRejected("CASE_CONFIG_INVALID")
        if entry["case_id"] != entry["incident_id"]:
            raise RouteRejected("CASE_CONFIG_INVALID")
        start = _utc(entry["window_start_utc"])
        end = _utc(entry["window_end_utc"])
        cutoff = _utc(entry["diagnostic_cutoff_utc"])
        if start is None or end is None or cutoff is None or not start < end:
            raise RouteRejected("CASE_CONFIG_INVALID")
        is_default = entry.get("default", False)
        if not isinstance(is_default, bool):
            raise RouteRejected("CASE_CONFIG_INVALID")
        entry["default"] = is_default
        defaults += int(is_default)
        if entry["case_id"] in seen:
            raise RouteRejected("CASE_CONFIG_INVALID")
        seen.add(str(entry["case_id"]))
        entries.append(entry)
    if defaults != 1:
        raise RouteRejected("CASE_CONFIG_INVALID")
    if entries != [_expected_case_pin()]:
        raise RouteRejected("CASE_CONFIG_INVALID")
    return entries


def resolve_case_pin(
    env: Mapping[str, str], case_id: object = None
) -> dict[str, object]:
    """Resolve one approved case pin by id; ``None`` selects the default.

    An unknown, malformed or unapproved id is rejected before any tool or
    model work happens. The returned pin carries no ``default`` flag.
    """
    entries = case_allowlist(env)
    if case_id is None:
        chosen = next(entry for entry in entries if entry["default"])
    else:
        if not isinstance(case_id, str) or not _CASE_ID_RE.fullmatch(case_id):
            raise RouteRejected("CASE_NOT_ALLOWLISTED")
        chosen = next(
            (entry for entry in entries if entry["case_id"] == case_id), None
        )
        if chosen is None:
            raise RouteRejected("CASE_NOT_ALLOWLISTED")
    pin = dict(chosen)
    pin.pop("default", None)
    return pin


def require_deployment_pins(
    env: Mapping[str, str],
    case_pin: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Resolve the one approved pin and require exact deployment pins.

    Every tool-calling path (discovery included) goes through here before
    any client exists. A supplied pin differing from the resolved pin is
    a mismatch, never a silent override.
    """
    resolved = resolve_case_pin(
        env, None if case_pin is None else case_pin.get("case_id")
    )
    if case_pin is not None and dict(case_pin) != resolved:
        raise RouteRejected("CASE_PIN_MISMATCH")
    if env.get(MCP_FUNCTION_ENV) != FUNCTION_FQN:
        raise RouteRejected("PIN_MISMATCH")
    if env.get(MCP_EXECUTION_MODE_ENV) != EXECUTION_MODE:
        raise RouteRejected("PIN_MISMATCH")
    return resolved


def validate_arguments(
    value: object, case_pin: Mapping[str, object] | None = None
) -> dict[str, str]:
    """Accept only the two closed v2 arguments with their pinned values.

    With a case pin, the expected service and evidence type come from that
    pin; without one, the built-in default case pins apply unchanged.
    """
    closed: Mapping[str, object] = CLOSED_ARGUMENTS
    if case_pin is not None:
        closed = {
            "p_evidence_type": case_pin.get("evidence_type"),
            "p_service_id": case_pin.get("service_id"),
        }
        if any(not isinstance(v, str) or not v for v in closed.values()):
            raise RouteRejected("CASE_PIN_MISMATCH")
    if not isinstance(value, Mapping):
        raise RouteRejected("ARGS_INVALID")
    if set(value) - set(closed):
        raise RouteRejected("ARG_OUT_OF_CONTRACT")
    prepared: dict[str, str] = {}
    for key, expected in closed.items():
        if key not in value:
            continue
        supplied = value[key]
        if supplied is None:
            continue
        if not isinstance(supplied, str) or supplied != expected:
            raise RouteRejected("ARG_OUT_OF_CONTRACT")
        prepared[key] = supplied
    return prepared


def _module_available(name: str) -> bool:
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):
        return False


def route_assertion(env: Mapping[str, str]) -> dict[str, object]:
    """Body-free statement of the route and slice from the running process."""
    pinned_fqn = env.get(MCP_FUNCTION_ENV, "")
    mode = env.get(MCP_EXECUTION_MODE_ENV, "")
    try:
        url = expected_server_url(env)
    except RouteRejected as error:
        return {
            "status": "REJECTED",
            "reason": error.reason,
            "function_fqn": FUNCTION_FQN,
        }
    try:
        allowlist = case_allowlist(env)
    except RouteRejected as error:
        return {
            "status": "REJECTED",
            "reason": error.reason,
            "function_fqn": FUNCTION_FQN,
        }
    status = "OK" if (pinned_fqn, mode) == (FUNCTION_FQN, EXECUTION_MODE) else "PIN_MISMATCH"
    return {
        "status": status,
        "observed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "function_fqn": FUNCTION_FQN,
        "pinned_function_fqn": pinned_fqn,
        "mcp_connection_name": MCP_CONNECTION_NAME,
        "mcp_server_url": url,
        "execution_mode": mode,
        "closed_arguments": dict(CLOSED_ARGUMENTS),
        "cases": [
            {
                "case_id": entry["case_id"],
                "split": entry["split"],
                "incident_id": entry["incident_id"],
            }
            for entry in allowlist
        ],
        "default_case_id": next(
            entry["case_id"] for entry in allowlist if entry["default"]
        ),
        "slice": dict(PINNED_SLICE),
        "slice_sha256": _digest(PINNED_SLICE),
        "sdk_available": _module_available("databricks.sdk"),
        "mcp_client_available": _module_available("databricks_langchain"),
        "denied_principal_configured": bool(env.get(DENIED_PRINCIPAL_SECRET_ENV)),
    }


def _default_workspace_client() -> Any:
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def _denied_workspace_client(env: Mapping[str, str]) -> Any:
    """Workspace client under the pinned denied principal, never the app SP."""
    secret = env.get(DENIED_PRINCIPAL_SECRET_ENV, "")
    if not secret:
        raise RouteRejected("DENIED_PRINCIPAL_NOT_CONFIGURED")
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient(
        host=f"https://{_pinned_host(env)}",
        client_id=DENIED_PRINCIPAL_CLIENT_ID,
        client_secret=secret,
    )


def _is_permission_denied(value: object) -> bool:
    """True only when the platform error carries the deny token itself."""
    return PERMISSION_DENIED_TOKEN in str(value)


def _default_client(servers: Sequence[Any]) -> Any:
    from databricks_langchain import DatabricksMultiServerMCPClient

    return DatabricksMultiServerMCPClient(list(servers))


def _default_server_factory(**kwargs: Any) -> Any:
    from databricks_langchain import DatabricksMCPServer

    constructor = getattr(DatabricksMCPServer, "from_uc_function", None)
    if constructor is None:
        raise RouteRejected("MCP_CONSTRUCTOR_UNAVAILABLE")
    return constructor(**kwargs)


def _tool_last_name(name: object) -> str:
    if not isinstance(name, str) or not name:
        return ""
    return name.replace("__", ".").rsplit(".", 1)[-1]


def _coerce_rows(result: object) -> list[Mapping[str, object]]:
    """Read a LangChain tool result without publishing provider content."""
    if (isinstance(result, Mapping) and result.get("isError") is True) or getattr(
        result, "is_error", False
    ):
        reason = (
            "PERMISSION_DENIED" if _is_permission_denied(result) else "TOOL_ERROR"
        )
        raise RouteRejected(reason)
    payload: object = result
    if (
        isinstance(payload, (list, tuple))
        and payload
        and all(
            isinstance(item, Mapping)
            and ("text" in item or "structuredContent" in item)
            for item in payload
        )
    ):
        # LangChain returns the MCP text content as a list of content blocks.
        # That list is an envelope, not the rows themselves.
        chunks: list[str] = []
        for item in payload:
            structured = item.get("structuredContent")
            if isinstance(structured, Mapping):
                payload = structured
                break
            text = item.get("text")
            if isinstance(text, str):
                chunks.append(text)
        else:
            payload = "".join(chunks)
    elif not isinstance(payload, (str, Mapping, list, tuple)):
        content = getattr(result, "content", None)
        if isinstance(content, list):
            chunks: list[str] = []
            for item in content:
                if isinstance(item, str):
                    chunks.append(item)
                elif isinstance(item, Mapping) and isinstance(item.get("text"), str):
                    chunks.append(item["text"])
            payload = "".join(chunks)
        elif isinstance(content, str):
            payload = content
        else:
            payload = None
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as error:
            raise RouteRejected("RESULT_UNPARSEABLE") from error
    if isinstance(payload, Mapping) and "columns" in payload and "rows" in payload:
        columns = payload["columns"]
        raw_rows = payload["rows"]
        if isinstance(columns, (list, tuple)) and isinstance(raw_rows, (list, tuple)):
            payload = [
                dict(zip(columns, row))
                for row in raw_rows
                if isinstance(row, (list, tuple))
            ]
    if isinstance(payload, (list, tuple)):
        rows = list(payload)
    elif isinstance(payload, Mapping):
        rows = []
        for key in ("rows", "result", "data"):
            candidate = payload.get(key)
            if isinstance(candidate, (list, tuple)):
                rows = list(candidate)
                break
        if not rows and "incident_id" in payload:
            rows = [payload]
    else:
        rows = []
    if not rows or any(not isinstance(row, Mapping) for row in rows):
        raise RouteRejected("RESULT_UNPARSEABLE")
    return rows


def _validate_row(
    row: Mapping[str, object], slice_pin: Mapping[str, object] | None = None
) -> dict[str, object]:
    """Check the returned row against every server-side slice pin.

    Without a pin the built-in default slice applies; with one, every pin
    (incident, environment, cutoff, batch, type, service and window) comes
    from the resolved approved case.
    """
    slice_map: Mapping[str, object] = PINNED_SLICE if slice_pin is None else slice_pin
    for key in ("incident_id", "environment_id", "evidence_type", "service_id"):
        if row.get(key) != slice_map[key]:
            raise RouteRejected("SLICE_MISMATCH")
    cutoff = _utc(row.get("diagnostic_cutoff_utc"))
    if cutoff != _utc(slice_map["diagnostic_cutoff_utc"]):
        raise RouteRejected("SLICE_MISMATCH")
    if row.get("source_batch_id") != slice_map["source_batch_id"]:
        raise RouteRejected("SLICE_MISMATCH")
    event_time = _utc(row.get("event_time_utc"))
    window_start = _utc(slice_map["event_time_start_utc"])
    window_end = _utc(slice_map["event_time_end_exclusive_utc"])
    available = _utc(row.get("source_available_at_utc"))
    if (
        event_time is None
        or available is None
        or window_start is None
        or window_end is None
        or not window_start <= event_time < window_end
        or available > cutoff
    ):
        raise RouteRejected("SLICE_MISMATCH")
    return {key: row[key] for key in _PUBLISHED_FIELDS if key in row}


def _rejection(
    run_id: str,
    error: RouteRejected,
    *,
    mcp_call_id: str | None = None,
) -> dict[str, object]:
    """A rejected result has no reference and no citation, on either side."""
    trace = {
        "kind": "MCP_PROBE",
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "status": "REJECTED",
        "reason": error.reason,
        "result_ref_id": None,
        "citation_id": None,
        "source_ids": {},
        "join_fields": ("run_id", "mcp_call_id", "result_ref_id", "citation_id"),
    }
    return {
        "status": "REJECTED",
        "reason": error.reason,
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "result": None,
        "reference": None,
        "citation": None,
        "trace_event": trace,
    }


async def _discover_only(client: Any) -> tuple[str, object]:
    tools = await client.get_tools(server_name=MCP_CONNECTION_NAME)
    if not isinstance(tools, (list, tuple)) or len(tools) != 1:
        raise RouteRejected("DISCOVERY_REJECTED")
    tool = tools[0]
    name = _tool_last_name(getattr(tool, "name", None))
    if name != FUNCTION_NAME:
        raise RouteRejected("DISCOVERY_REJECTED")
    exposed = getattr(tool, "args", None)
    if exposed is not None:
        if not isinstance(exposed, Mapping) or set(exposed) - set(CLOSED_ARGUMENTS):
            raise RouteRejected("DISCOVERY_REJECTED")
    return name, exposed


def discover_tool(
    env: Mapping[str, str],
    *,
    workspace_client_factory: Callable[[], Any] = _default_workspace_client,
    server_factory: Callable[..., Any] = _default_server_factory,
    client_factory: Callable[[Sequence[Any]], Any] = _default_client,
) -> dict[str, object]:
    """Discover the pinned tool only (no call); used to time description phases."""
    require_deployment_pins(env)
    url = expected_server_url(env)
    workspace_client = workspace_client_factory()
    server = server_factory(
        catalog=CATALOG,
        schema=SCHEMA,
        name=MCP_CONNECTION_NAME,
        function_name=FUNCTION_NAME,
        workspace_client=workspace_client,
        timeout=30.0,
        handle_tool_error=False,
    )
    if getattr(server, "url", url) != url:
        raise RouteRejected("ROUTE_MISMATCH")
    client = client_factory([server])
    name, exposed = asyncio.run(_discover_only(client))
    argument_names = sorted(exposed) if isinstance(exposed, Mapping) else []
    return {"tool_name": name, "argument_names": argument_names}


async def _discover_and_call(
    client: Any, arguments: Mapping[str, str], call_id: str
) -> tuple[str, object]:
    tools = await client.get_tools(server_name=MCP_CONNECTION_NAME)
    if not isinstance(tools, (list, tuple)) or len(tools) != 1:
        raise RouteRejected("DISCOVERY_REJECTED")
    tool = tools[0]
    if _tool_last_name(getattr(tool, "name", None)) != FUNCTION_NAME:
        raise RouteRejected("DISCOVERY_REJECTED")
    exposed = getattr(tool, "args", None)
    if exposed is not None:
        if not isinstance(exposed, Mapping) or set(exposed) - set(CLOSED_ARGUMENTS):
            raise RouteRejected("DISCOVERY_REJECTED")
    result = await tool.ainvoke(dict(arguments))
    return _tool_last_name(getattr(tool, "name", None)), result


def run_mcp_probe(
    arguments: object,
    *,
    env: Mapping[str, str],
    workspace_client_factory: Callable[[], Any] = _default_workspace_client,
    server_factory: Callable[..., Any] = _default_server_factory,
    client_factory: Callable[[Sequence[Any]], Any] = _default_client,
    run_id_factory: Callable[[], str] = lambda: "run_" + uuid.uuid4().hex,
    call_id_factory: Callable[[], str] = lambda: "call_" + uuid.uuid4().hex,
    case_pin: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Discover, call and project one pinned Gold row under the App runtime.

    The case pin is resolved against the deployment allowlist here, on
    every path; any incoherent pin is rejected before discovery or call.
    """
    run_id = run_id_factory()
    try:
        resolved_pin = require_deployment_pins(env, case_pin)
        slice_map: Mapping[str, object] = _pin_slice(resolved_pin)
        validated = validate_arguments(arguments, resolved_pin)
        url = expected_server_url(env)
    except RouteRejected as error:
        return _rejection(run_id, error)

    mcp_call_id: str | None = None
    try:
        workspace_client = workspace_client_factory()
        server = server_factory(
            catalog=CATALOG,
            schema=SCHEMA,
            name=MCP_CONNECTION_NAME,
            function_name=FUNCTION_NAME,
            workspace_client=workspace_client,
            timeout=30.0,
            handle_tool_error=False,
        )
        if getattr(server, "url", url) != url:
            raise RouteRejected("ROUTE_MISMATCH")
        client = client_factory([server])
        mcp_call_id = call_id_factory()
        tool_name, result = asyncio.run(_discover_and_call(client, validated, mcp_call_id))
        rows = _coerce_rows(result)
        if len(rows) != slice_map["row_limit"]:
            raise RouteRejected("ROW_COUNT_MISMATCH")
        published = _validate_row(rows[0], slice_map)
    except RouteRejected as error:
        return _rejection(run_id, error, mcp_call_id=mcp_call_id)
    except Exception as error:
        reason = (
            "PERMISSION_DENIED"
            if _is_permission_denied(error)
            else "TOOL_CALL_FAILED"
        )
        return _rejection(
            run_id, RouteRejected(reason), mcp_call_id=mcp_call_id
        )

    source_ids = {
        "incident_id": published.get("incident_id"),
        "evidence_id": published.get("evidence_id"),
        "source_record_id": published.get("source_record_id"),
        "source_batch_id": published.get("source_batch_id"),
        "payload_sha256": published.get("payload_sha256"),
        "source_version": published.get("source_version"),
    }
    reference = {
        "ref_id": "ref_" + _digest(source_ids)[:24],
        "source_ids": source_ids,
        "source_pointer": f"{CATALOG}.{SCHEMA}.incident_timeline@{slice_map['source_batch_id']}",
    }
    citation = {
        "citation_id": "cite_" + reference["ref_id"][4:],
        "ref_id": reference["ref_id"],
        "function_fqn": FUNCTION_FQN,
        "slice_sha256": _digest(slice_map),
    }
    trace = {
        "kind": "MCP_PROBE",
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "status": "OK",
        "tool": tool_name,
        "result_ref_id": reference["ref_id"],
        "citation_id": citation["citation_id"],
        "source_ids": source_ids,
        "join_fields": ("run_id", "mcp_call_id", "result_ref_id", "citation_id"),
    }
    return {
        "status": "OK",
        "reason": "NONE",
        "run_id": run_id,
        "mcp_call_id": mcp_call_id,
        "arguments_applied": validated,
        "route": {
            "function_fqn": FUNCTION_FQN,
            "mcp_connection_name": MCP_CONNECTION_NAME,
            "mcp_server_url": url,
            "execution_mode": EXECUTION_MODE,
        },
        "row_count": len(rows),
        "result": published,
        "reference": reference,
        "citation": citation,
        "trace_event": trace,
    }


def run_probe_request(body: object, env: Mapping[str, str]) -> dict[str, object]:
    """HTTP entry point: only closed arguments are forwarded, never raw JSON."""
    arguments = body.get("arguments") if isinstance(body, Mapping) else None
    if not isinstance(arguments, Mapping):
        run_id = "run_" + uuid.uuid4().hex
        return _rejection(run_id, RouteRejected("ARGS_INVALID"))
    return run_mcp_probe(arguments, env=env)


def run_denied_probe_request(
    body: object,
    env: Mapping[str, str],
    *,
    denied_workspace_client_factory: Callable[[], Any] | None = None,
    server_factory: Callable[..., Any] = _default_server_factory,
    client_factory: Callable[[Sequence[Any]], Any] = _default_client,
    run_id_factory: Callable[[], str] = lambda: "run_" + uuid.uuid4().hex,
    call_id_factory: Callable[[], str] = lambda: "call_" + uuid.uuid4().hex,
) -> dict[str, object]:
    """Negative entry point: same closed probe under the denied principal only.

    Route, pins and arguments are identical to the positive probe; only the
    credential changes. Without the secret-resource credential this fails
    closed instead of silently calling under the app principal.
    """
    arguments = body.get("arguments") if isinstance(body, Mapping) else None
    if not isinstance(arguments, Mapping):
        return _rejection(run_id_factory(), RouteRejected("ARGS_INVALID"))
    try:
        validate_arguments(arguments)
    except RouteRejected as error:
        return _rejection(run_id_factory(), error)
    if not env.get(DENIED_PRINCIPAL_SECRET_ENV):
        return _rejection(
            run_id_factory(), RouteRejected("DENIED_PRINCIPAL_NOT_CONFIGURED")
        )
    factory = denied_workspace_client_factory or (
        lambda: _denied_workspace_client(env)
    )
    return run_mcp_probe(
        arguments,
        env=env,
        workspace_client_factory=factory,
        server_factory=server_factory,
        client_factory=client_factory,
        run_id_factory=run_id_factory,
        call_id_factory=call_id_factory,
    )
