"""Minimal Databricks Apps deployment probe.

This app exists to prove a deployment, not to investigate incidents. In one
bounded process it reports:

- ``GET /health`` -- liveness for the Databricks Apps deployment health
  check. It performs no credential, network or model work.
- ``GET /probe`` -- a body-free assertion about the running deployment: the
  app/workspace identifiers the runtime injected, a reduced form of the app
  service principal client ID, the pinned config/prompt/model versions, the
  pinned trace sink, the declared dependency state, and (through the SDK,
  using only the OAuth credentials the runtime injects for the app service
  principal) the effective current-user identity.
- ``POST /probe/model`` -- one minimal model-route probe under the app
  service principal: a single short request to the already approved model
  route with the pinned probe prompt. The secret arrives through the app
  secret resource (``MODEL_API_KEY`` env), never through source or config
  literals. The response body is discarded; only a closed status label,
  token counters the route returned, finish-reason class and latency are
  reported. No provider message, header or credential leaves this module.

- ``POST /probe/mcp/denied-principal`` -- the same closed MCP probe under a
  pinned denied-principal credential supplied by an app secret resource.
  It fails closed when that credential is not configured and never falls
  back to the app service principal.
- ``POST /probe/memory/checkpoint`` / ``GET /probe/memory/resume`` -- cross-
  session investigation memory over the bound Lakebase database: one session
  appends a checkpoint, a later session reads it back and may cite only when
  it classifies fresh against the presented incident/service/batch/snapshot
  and evidence references.
- ``POST /probe/investigate`` -- one bounded model-and-tool investigation
  arm selected by a closed request body (``direct`` programmatic call,
  ``preload`` whose tool schema reaches the model before its first step,
  or ``on-demand`` whose schema reaches the model only after it selects
  the tool by name, for a second-step re-proposal that is validated
before the single tool call). An optional ``case_id`` selects one case from
  the deployment allowlist (``APP_CASE_ALLOWLIST_JSON``); an unapproved case
  is rejected before any model or tool work. At most one tool call and two
  model steps; the response is a body-free summary and a citation appears
  only when the tool leg granted one in this request. A completed arm also
  publishes one
claim-level producer-schema bundle minted from that same delivery into
the app-owned bundle store; the response itself stays body-free.
- ``POST /probe/producer-output`` -- one claim-level producer run with no
  caller input at all: the closed MCP route delivers the pinned Gold row
  under the app service principal, a checkpoint built from exactly that
  delivery is appended and read back fresh, both legs are composed into one
  ``answer-producer-output/v1`` case carrying the granted citation, the
  delivered evidence keys, memory state and a ``trace_event`` whose join
  fields appear on both sides of any later readback, and the bundle is
  persisted as a versioned row in the app-owned Lakebase store. The response
  is a body-free summary (counts, join keys, hashes); bundle bytes never
  leave the platform over HTTP. Placing the bundle into the scorer zone
  stays a separate trusted-setup step that reads the stored row
  server-side; this route never sees labels.
- ``GET /probe/lakebase`` -- one bounded read-only Lakebase round trip: the
  runtime-injected ``PG*`` settings for the bound ``postgres`` resource,
  a short-lived database credential minted by the app service principal
  through the SDK, ``SELECT 1``, and the privileges/role attributes
  actually observed for the effective database identity. It fails closed
  when the binding settings are absent and never accepts a credential
  from request input.

Business inference stays in the investigation core package; the probes read
no project data and no labels. The producer-output route reads exactly one
pinned Gold row through the closed MCP function above and the app-owned
memory checkpoint built from that delivery -- nothing else.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


MODEL_ROUTE_URL = "https://opencode.ai/inference/go/openai/v1/chat/completions"
PROBE_PROMPT = "Reply with exactly: OK"
PROBE_MODEL_TIMEOUT_S = 20.0
PROBE_MAX_TOKENS = 8
MAX_RESPONSE_BYTES = 262_144
MAX_PROBE_BODY_BYTES = 4_096
USER_AGENT = "ai-incident-commander/1.0"

_MCP_ROUTE: object | None = None
_LAKEBASE_PROBE: object | None = None
_MEMORY_CHECKPOINT: object | None = None
_PRODUCER_OUTPUT: object | None = None
_PRODUCER_BUNDLE_STORE: object | None = None
_INVESTIGATE_PROBE: object | None = None


def _load_mcp_route():
    """Load the sibling route module without changing the process import path."""
    global _MCP_ROUTE
    if _MCP_ROUTE is None:
        spec = importlib.util.spec_from_file_location(
            "incident_mcp_route", Path(__file__).with_name("mcp_route.py")
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("MCP_ROUTE_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _MCP_ROUTE = module
    return _MCP_ROUTE


def _load_lakebase_probe():
    """Load the sibling Lakebase probe module without changing the import path."""
    global _LAKEBASE_PROBE
    if _LAKEBASE_PROBE is None:
        spec = importlib.util.spec_from_file_location(
            "incident_lakebase_probe", Path(__file__).with_name("lakebase_probe.py")
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("LAKEBASE_PROBE_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _LAKEBASE_PROBE = module
    return _LAKEBASE_PROBE


def _load_memory_checkpoint():
    """Load the sibling memory checkpoint module without changing imports."""
    global _MEMORY_CHECKPOINT
    if _MEMORY_CHECKPOINT is None:
        spec = importlib.util.spec_from_file_location(
            "incident_memory_checkpoint", Path(__file__).with_name("memory_checkpoint.py")
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("MEMORY_CHECKPOINT_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        _MEMORY_CHECKPOINT = module
    return _MEMORY_CHECKPOINT


def _load_producer_output():
    """Load the sibling producer composer without changing imports."""
    global _PRODUCER_OUTPUT
    if _PRODUCER_OUTPUT is None:
        spec = importlib.util.spec_from_file_location(
            "incident_producer_output", Path(__file__).with_name("producer_output.py")
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("PRODUCER_OUTPUT_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _PRODUCER_OUTPUT = module
    return _PRODUCER_OUTPUT


def _load_producer_bundle_store():
    """Load the sibling bundle store without changing imports."""
    global _PRODUCER_BUNDLE_STORE
    if _PRODUCER_BUNDLE_STORE is None:
        spec = importlib.util.spec_from_file_location(
            "incident_producer_bundle_store",
            Path(__file__).with_name("producer_bundle_store.py"),
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("PRODUCER_BUNDLE_STORE_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _PRODUCER_BUNDLE_STORE = module
    return _PRODUCER_BUNDLE_STORE


def _load_investigate_probe():
    """Load the sibling investigate probe module without changing imports."""
    global _INVESTIGATE_PROBE
    if _INVESTIGATE_PROBE is None:
        spec = importlib.util.spec_from_file_location(
            "incident_investigate_probe",
            Path(__file__).with_name("investigate_probe.py"),
        )
        if spec is None or spec.loader is None:
            raise RuntimeError("INVESTIGATE_PROBE_UNAVAILABLE")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _INVESTIGATE_PROBE = module
    return _INVESTIGATE_PROBE


def _producer_bundle_store():
    """Build the bundle leg: append the composed bundle to Lakebase.

    Uses the same bound-Lakebase connection factory as the memory routes
    (short-lived credential minted by the app service principal per call).
    Any store failure collapses to a closed summary status; the composed
    case is never echoed instead.
    """
    store_module = _load_producer_bundle_store()
    memory_module = _load_memory_checkpoint()

    def store(bundle):
        try:
            connect = _memory_connect()
        except (store_module.StoreUnavailable, memory_module.StoreUnavailable):
            return {"stored": False, "bundle_version": None, "bundle_sha256": None}
        try:
            appended = store_module.ProducerBundleStore(connect).append(bundle)
        except store_module.StoreUnavailable:
            return {"stored": False, "bundle_version": None, "bundle_sha256": None}
        return {
            "stored": True,
            "bundle_version": appended["bundle_version"],
            "bundle_sha256": appended["bundle_sha256"],
        }

    return store


def _producer_memory_verify():
    """Build the producer memory leg: append the delivery, then resume it.

    The write payload and resume query arrive fully built by the composer
    from the MCP delivery; this leg only supplies the bound Lakebase
    connection factory. A store that cannot be built is reported as a
    closed state, never as a fallback.
    """
    memory = _load_memory_checkpoint()

    def verify(write_payload, resume_query):
        try:
            connect = _memory_connect()
        except memory.StoreUnavailable:
            return {"state": "STORE_UNAVAILABLE", "checkpoint_id": None}
        written = memory.write_checkpoint(connect, write_payload)
        if written.get("status") != "WRITTEN":
            state = written.get("status")
            return {
                "state": state if isinstance(state, str) else "STORE_UNAVAILABLE",
                "checkpoint_id": None,
            }
        resumed = memory.resume_checkpoint(connect, resume_query)
        state = resumed.get("status")
        checkpoint_id = resumed.get("checkpoint_id")
        return {
            "state": state if isinstance(state, str) else "STORE_UNAVAILABLE",
            "checkpoint_id": checkpoint_id if isinstance(checkpoint_id, str) else None,
        }

    return verify


def _memory_connect():
    """Build the per-request Lakebase connection factory for memory routes.

    Credentials are minted by the app service principal itself, through the
    Lakebase probe module's public helpers; nothing is accepted from the
    request.  Tests replace this factory so no test touches a credential.
    """
    memory = _load_memory_checkpoint()
    lakebase = _load_lakebase_probe()
    return memory.make_connect_from_env(
        os.environ,
        credential_minter=lakebase.mint_database_credential,
        connector=lakebase.connect_postgres,
    )


_FINISH_REASONS = frozenset({"stop", "length", "tool_calls", "content_filter"})
_QUOTA_ERROR_TYPES = frozenset({"QuotaExceededError", "insufficient_quota"})
_USAGE_KEYS = (
    ("prompt_tokens", "input_tokens"),
    ("completion_tokens", "output_tokens"),
    ("total_tokens", "total_tokens"),
)

# A transport returns (status_code, parsed JSON body). Tests replace it so no
# test ever touches the network or a real credential.
Transport = Callable[[str, bytes, Mapping[str, str], float], tuple[int, Mapping[str, object]]]


def _urllib_transport(
    url: str, body: bytes, headers: Mapping[str, str], timeout_s: float
) -> tuple[int, Mapping[str, object]]:
    request = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
    try:
        with urllib.request.urlopen(request, timeout=timeout_s) as response:
            raw = response.read(MAX_RESPONSE_BYTES)
            status = int(response.status)
    except urllib.error.HTTPError as error:
        raw = error.read(MAX_RESPONSE_BYTES)
        status = int(error.code)
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        parsed = {}
    return status, parsed if isinstance(parsed, dict) else {}


def reduced_identifier(value: str) -> dict[str, str] | None:
    """Reduced form of a principal identifier: hash prefix plus suffix.

    The full identifier is never needed to match a pin: the deployment
    evidence hashes the pinned service principal ID the same way.
    """
    if not value:
        return None
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    return {"sha256_prefix16": digest[:16], "suffix4": value[-4:]}


def dependency_report() -> dict[str, object]:
    """Declared dependency state without importing heavy modules eagerly."""
    report: dict[str, object] = {}
    for dist_name, module_name in (("databricks-sdk", "databricks.sdk"),):
        if importlib.util.find_spec(module_name) is None:
            report[dist_name] = {"present": False}
            continue
        try:
            version = importlib.metadata.version(dist_name)
        except importlib.metadata.PackageNotFoundError:
            version = "unknown"
        report[dist_name] = {"present": True, "version": version}
    return report


def sdk_identity_check() -> dict[str, object]:
    """Effective identity read through the SDK under runtime credentials.

    Failures expose the exception class and a message fingerprint, never the
    SDK message itself, which may contain request details.
    """
    if importlib.util.find_spec("databricks.sdk") is None:
        return {"status": "SDK_UNAVAILABLE"}
    try:
        from databricks.sdk import WorkspaceClient

        me = WorkspaceClient().current_user.me()
    except Exception as error:
        message_digest = hashlib.sha256(
            str(error).encode("utf-8", errors="replace")
        ).hexdigest()[:16]
        return {
            "status": "SDK_CALL_FAILED",
            "error_type": type(error).__name__,
            "error_message_reduced": f"sha256:{message_digest}",
        }
    user_name = getattr(me, "user_name", None)
    user_id = getattr(me, "id", None)
    if (
        not isinstance(user_name, str)
        or not user_name
        or not isinstance(user_id, str)
        or not user_id
    ):
        return {"status": "SDK_IDENTITY_MISSING"}
    return {"status": "OK", "user_name": user_name, "user_id": user_id}


def runtime_assertion(
    env: Mapping[str, str],
    *,
    identity_check: Callable[[], dict[str, object]] = sdk_identity_check,
    dependencies: Callable[[], dict[str, object]] = dependency_report,
) -> dict[str, object]:
    """Body-free assertion about the deployment this process runs in."""
    client_id = env.get("DATABRICKS_CLIENT_ID", "")
    return {
        "observed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "deployment_id": "not_exposed",
        "app_name": env.get("DATABRICKS_APP_NAME", ""),
        "workspace_id": env.get("DATABRICKS_WORKSPACE_ID", ""),
        "host": env.get("DATABRICKS_HOST", ""),
        "app_port_present": bool(env.get("DATABRICKS_APP_PORT") or env.get("PORT")),
        "app_sp": reduced_identifier(client_id),
        "config_version": env.get("APP_CONFIG_VERSION", ""),
        "prompt_version": env.get("APP_PROMPT_VERSION", ""),
        "model_adapter_config_id": env.get("APP_MODEL_ADAPTER_CONFIG_ID", ""),
        "model_id": env.get("APP_MODEL_ID", ""),
        "trace_sink_id": env.get("APP_TRACE_SINK_ID", ""),
        "python_version": platform.python_version(),
        "dependencies": dependencies(),
        "secret_resource_configured": bool(env.get("MODEL_API_KEY")),
        "effective_identity": identity_check(),
    }


def _usage_counts(body: Mapping[str, object]) -> dict[str, int]:
    usage = body.get("usage")
    if not isinstance(usage, Mapping):
        return {}
    counts: dict[str, int] = {}
    for wire_key, out_key in _USAGE_KEYS:
        value = usage.get(wire_key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            counts[out_key] = value
    return counts


def _error_class(status: int, body: Mapping[str, object]) -> str:
    error = body.get("error")
    error_type = error.get("type") if isinstance(error, Mapping) else None
    if status == 429 or status == 402 or error_type in _QUOTA_ERROR_TYPES:
        return "QUOTA_OR_BILLING"
    if status in (401, 403):
        return "AUTH_REJECTED"
    if status == 400:
        return "REQUEST_REJECTED"
    return "HTTP_ERROR"


def run_model_probe(
    env: Mapping[str, str],
    *,
    transport: Transport = _urllib_transport,
    timeout_s: float = PROBE_MODEL_TIMEOUT_S,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """One bounded request to the approved model route; body discarded.

    Fails closed before any network call when the secret resource injected
    no value. The returned mapping carries no content, header or credential.
    """
    credential = env.get("MODEL_API_KEY", "")
    if not credential:
        return {"status": "SECRET_RESOURCE_MISSING", "error_class": "NOT_ATTEMPTED"}
    model_id = env.get("APP_MODEL_ID", "")
    if not model_id:
        return {"status": "MODEL_PIN_MISSING", "error_class": "CONFIGURATION_MISSING"}
    payload = {
        "model": model_id,
        "messages": [{"role": "user", "content": PROBE_PROMPT}],
        "max_tokens": PROBE_MAX_TOKENS,
    }
    headers = {
        "Authorization": f"Bearer {credential}",
        "Content-Type": "application/json",
        "x-opencode-session": "ses_" + uuid.uuid4().hex,
        "User-Agent": USER_AGENT,
    }
    started = clock()
    try:
        status, body = transport(
            MODEL_ROUTE_URL, json.dumps(payload).encode("utf-8"), headers, timeout_s
        )
    except Exception:
        return {
            "status": "TRANSPORT_FAILED",
            "error_class": "TRANSPORT_FAILED",
            "latency_ms": round((clock() - started) * 1000),
        }
    latency_ms = round((clock() - started) * 1000)
    result: dict[str, object] = {
        "status_code": status,
        "latency_ms": latency_ms,
        "model_adapter_config_id": env.get("APP_MODEL_ADAPTER_CONFIG_ID", ""),
        "prompt_version": env.get("APP_PROMPT_VERSION", ""),
    }
    if not 200 <= status < 300:
        result.update(status="FAILED", error_class=_error_class(status, body))
        return result
    choices = body.get("choices")
    first = choices[0] if isinstance(choices, list) and choices else {}
    message = first.get("message") if isinstance(first, Mapping) else None
    content = message.get("content") if isinstance(message, Mapping) else None
    finish = first.get("finish_reason") if isinstance(first, Mapping) else None
    result.update(
        status="OK" if isinstance(content, str) and content else "EMPTY_CONTENT",
        error_class="NONE",
        finish_reason=finish if finish in _FINISH_REASONS else "OTHER",
        content_present=isinstance(content, str) and bool(content),
        usage=_usage_counts(body),
    )
    return result


class ProbeHandler(BaseHTTPRequestHandler):
    """JSON-only handler; fixed paths, no request data is echoed or logged."""

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib name
        return None

    def _send_json(self, status: int, payload: Mapping[str, object]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json_body(self, max_bytes: int = MAX_PROBE_BODY_BYTES) -> object | None:
        """Read a bounded request body; malformed input is never echoed."""
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            return None
        try:
            length = int(raw_length)
        except ValueError:
            return None
        if length < 0 or length > max_bytes:
            return None
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None

    def do_GET(self) -> None:
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        elif self.path == "/probe":
            self._send_json(200, runtime_assertion(os.environ))
        elif self.path == "/probe/mcp/route":
            self._send_json(200, _load_mcp_route().route_assertion(os.environ))
        elif self.path == "/probe/lakebase":
            self._send_json(200, _load_lakebase_probe().run_lakebase_probe(os.environ))
        elif urllib.parse.urlsplit(self.path).path == "/probe/memory/resume":
            query = {
                key: values[0]
                for key, values in urllib.parse.parse_qs(
                    urllib.parse.urlsplit(self.path).query
                ).items()
            }
            memory = _load_memory_checkpoint()
            try:
                connect = _memory_connect()
            except memory.StoreUnavailable as error:
                self._send_json(
                    200,
                    {
                        "status": "STORE_UNAVAILABLE",
                        "error_class": "STORE_UNAVAILABLE",
                        "reason": error.code,
                        "stage": error.stage,
                        "citation_allowed": False,
                    },
                )
                return
            self._send_json(200, memory.resume_checkpoint(connect, query))
        else:
            self._send_json(404, {"status": "not_found"})

    def do_POST(self) -> None:
        if self.path == "/probe/model":
            self._send_json(200, run_model_probe(os.environ))
        elif self.path == "/probe/mcp":
            self._send_json(
                200, _load_mcp_route().run_probe_request(self._json_body(), os.environ)
            )
        elif self.path == "/probe/mcp/denied-principal":
            self._send_json(
                200,
                _load_mcp_route().run_denied_probe_request(
                    self._json_body(), os.environ
                ),
            )
        elif self.path == "/probe/investigate":
            investigate = _load_investigate_probe()
            route = _load_mcp_route()
            self._send_json(
                200,
                investigate.run_investigate_request(
                    self._json_body(),
                    os.environ,
                    model_transport=_urllib_transport,
                    discover_tool=lambda: route.discover_tool(os.environ),
                    mcp_run=lambda args, case_pin: route.run_mcp_probe(
                        args, env=os.environ, case_pin=case_pin
                    ),
                    validate_arguments=route.validate_arguments,
                    resolve_case=lambda case_id: route.resolve_case_pin(
                        os.environ, case_id
                    ),
                    bundle_store=_producer_bundle_store(),
                ),
            )
        elif self.path == "/probe/producer-output":
            producer = _load_producer_output()
            route = _load_mcp_route()
            self._send_json(
                200,
                producer.run_producer_output(
                    os.environ,
                    mcp_run=lambda env: route.run_mcp_probe({}, env=env),
                    memory_verify=_producer_memory_verify(),
                    bundle_store=_producer_bundle_store(),
                ),
            )
        elif self.path == "/probe/memory/checkpoint":
            memory = _load_memory_checkpoint()
            try:
                connect = _memory_connect()
            except memory.StoreUnavailable as error:
                self._send_json(
                    200,
                    {
                        "status": "STORE_UNAVAILABLE",
                        "error_class": "STORE_UNAVAILABLE",
                        "reason": error.code,
                        "stage": error.stage,
                        "citation_allowed": False,
                    },
                )
                return
            self._send_json(
                200,
                memory.write_checkpoint(
                    connect, self._json_body(memory.MAX_BODY_BYTES)
                ),
            )
        else:
            self._send_json(404, {"status": "not_found"})


def main() -> None:
    raw_port = os.environ.get("DATABRICKS_APP_PORT") or os.environ.get("PORT") or "8001"
    port = int(raw_port)
    server = ThreadingHTTPServer(("0.0.0.0", port), ProbeHandler)
    print(f"probe app listening on port {port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
