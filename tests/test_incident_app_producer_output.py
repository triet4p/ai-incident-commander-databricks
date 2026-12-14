"""Local contracts for the app's claim-level producer-output route.

Everything here uses inline pins and fake MCP/memory legs: these tests prove
the composition contract (producer schema shape, citation grants matching
delivered evidence, join keys present on both the case and its trace event,
fail-closed behavior) without contacting Databricks or reading project
data. They are not platform evidence.
"""

from __future__ import annotations

import http.client
import importlib.util
import json
import sys
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

_APP_DIR = Path(__file__).resolve().parents[1] / "apps" / "ai-incident-commander"


def _load(name: str, filename: str, directory: Path = _APP_DIR):
    spec = importlib.util.spec_from_file_location(name, directory / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


producer = _load("incident_producer_output_test", "producer_output.py")
app = _load("incident_probe_app_for_producer", "app.py")

_EVIDENCE_ID = "alert-event-7833dcfaab20766eff32d196"
_PAYLOAD_SHA = "1c8e6950a19eb39ccbb743ba36eaf068c1ed392b9dfb3fc63dff32872e80323f"
_POINTER = "ai_incident_commander.gold_layer.incident_timeline@batch-53eee30947ff7e5efef6a515"
_ENV = {"APP_CONFIG_VERSION": "incident-app-config/v1"}


def _mcp_ok(**published_overrides: object) -> dict[str, object]:
    published = {
        "incident_id": producer.INCIDENT_ID,
        "evidence_type": "ALERT_EVENT",
        "evidence_id": _EVIDENCE_ID,
        "source_version": "v1",
        "environment_id": producer.ENVIRONMENT_ID,
        "service_id": producer.SERVICE_ID,
        "source_batch_id": producer.BATCH_ID,
        "source_record_id": "src-1",
        "payload_sha256": _PAYLOAD_SHA,
        "business_sha256": "b" * 64,
        "contract_version": "v1",
        "generator_version": "inline",
        "diagnostic_cutoff_utc": producer.CUTOFF_UTC,
        "source_available_at_utc": "2030-04-15T14:00:00Z",
    }
    published.update(published_overrides)
    return {
        "status": "OK",
        "reason": "NONE",
        "run_id": "run_" + "a" * 32,
        "mcp_call_id": "call_" + "c" * 32,
        "result": published,
        "reference": {"ref_id": "ref_" + "d" * 24, "source_pointer": _POINTER},
        "citation": {"citation_id": "cite_" + "e" * 24, "ref_id": "ref_" + "d" * 24},
    }


def _memory_fresh(captured: dict[str, object]):
    def verify(write_payload, resume_query):
        captured["write_payload"] = write_payload
        captured["resume_query"] = resume_query
        return {"state": "FOUND_FRESH", "checkpoint_id": "chk1_" + "f" * 64}

    return verify


def _run(mcp_result, memory_verify, clock_values=(100.0, 100.25)):
    ticks = iter(clock_values)
    return producer.compose_bundle(
        _ENV,
        mcp_run=lambda env: mcp_result,
        memory_verify=memory_verify,
        clock=lambda: next(ticks),
    )


def test_published_case_carries_granted_citation_and_join_keys() -> None:
    captured: dict[str, object] = {}
    bundle = _run(_mcp_ok(), _memory_fresh(captured))

    assert bundle["schema"] == "answer-producer-output/v1"
    assert bundle["split"] == "dev"
    case = bundle["cases"][0]
    assert case["case_id"] == producer.INCIDENT_ID
    assert case["split"] == "dev"
    assert case["status"] == "PUBLISHED"

    claim = case["claims"][0]
    assert claim["claim_id"] == f"claim_{_EVIDENCE_ID}"
    assert claim["section"] == "TIMELINE"
    assert claim["citations"] == [
        {"citation_id": "cite_" + "e" * 24, "evidence_key": _EVIDENCE_ID}
    ]
    assert case["grants"] == {"cite_" + "e" * 24: _EVIDENCE_ID}
    assert case["delivered_evidence_keys"] == [_EVIDENCE_ID]
    assert case["trace_complete"] is True
    assert case["gap_claim_present"] is False
    assert case["metrics"] == {"end_to_end_ms": 250, "tool_calls": 1}

    pins = case["pins"]
    assert pins["run_id"] == "run_" + "a" * 32
    assert pins["mcp_call_id"] == "call_" + "c" * 32
    assert pins["memory_state"] == "FOUND_FRESH"
    assert pins["memory_checkpoint_id"] == "chk1_" + "f" * 64
    assert pins["snapshot_sha256"] == producer.SNAPSHOT_SHA256
    assert pins["batch_id"] == producer.BATCH_ID

    trace = case["trace_event"]
    for key in ("run_id", "mcp_call_id", "citation_id", "ref_id"):
        assert trace[key]
        assert pins[key] == trace[key] if key in pins else True
    assert trace["evidence_id"] == _EVIDENCE_ID
    assert trace["started_at_utc"].endswith("Z")
    assert trace["duration_ms"] == 250

    write_payload = captured["write_payload"]
    assert write_payload["incident_id"] == producer.INCIDENT_ID
    assert write_payload["evidence_refs"] == [
        {
            "evidence_key": _EVIDENCE_ID,
            "evidence_kind": "ALERT_EVENT",
            "content_sha256": _PAYLOAD_SHA,
            "source_pointer": _POINTER,
        }
    ]
    resume_query = captured["resume_query"]
    assert resume_query["evidence_refs"] == f"{_EVIDENCE_ID}:{_PAYLOAD_SHA}"
    assert resume_query["retrieval_snapshot_sha256"] == producer.SNAPSHOT_SHA256


def test_mcp_rejection_publishes_nothing_and_skips_memory() -> None:
    calls: list[object] = []

    def verify(write_payload, resume_query):
        calls.append((write_payload, resume_query))
        return {"state": "FOUND_FRESH", "checkpoint_id": "chk1_x"}

    rejected = {
        "status": "REJECTED",
        "reason": "TOOL_CALL_FAILED",
        "run_id": "run_" + "a" * 32,
        "mcp_call_id": "call_" + "c" * 32,
        "result": None,
        "reference": None,
        "citation": None,
    }
    bundle = _run(rejected, verify)
    case = bundle["cases"][0]

    assert case["status"] == "TRANSPORT_FAILED"
    assert case["claims"] == []
    assert case["grants"] == {}
    assert case["delivered_evidence_keys"] == []
    assert case["trace_complete"] is False
    assert case["pins"]["memory_state"] == "NOT_RUN"
    assert case["trace_event"]["citation_id"] is None
    assert calls == []


def test_memory_unavailable_keeps_grant_but_marks_trace_incomplete() -> None:
    bundle = _run(
        _mcp_ok(),
        lambda write_payload, resume_query: {
            "state": "STORE_UNAVAILABLE",
            "checkpoint_id": None,
        },
    )
    case = bundle["cases"][0]

    assert case["status"] == "PUBLISHED"
    assert case["grants"] == {"cite_" + "e" * 24: _EVIDENCE_ID}
    assert case["trace_complete"] is False
    assert case["pins"]["memory_state"] == "STORE_UNAVAILABLE"
    assert case["pins"]["memory_checkpoint_id"] is None


def test_malformed_delivery_fails_closed_without_claims() -> None:
    calls: list[object] = []
    bundle = _run(
        _mcp_ok(payload_sha256="not-a-hash"),
        lambda w, q: calls.append((w, q)) or {"state": "FOUND_FRESH"},
    )
    case = bundle["cases"][0]

    assert case["status"] == "TRANSPORT_FAILED"
    assert case["claims"] == []
    assert case["delivered_evidence_keys"] == []
    assert calls == []


def test_summary_is_body_free_and_bundle_goes_to_store() -> None:
    captured: dict[str, object] = {}

    def fake_store(bundle):
        captured["bundle"] = bundle
        return {
            "stored": True,
            "bundle_version": 3,
            "bundle_sha256": "f" * 64,
        }

    ticks = iter((100.0, 100.25))
    summary = producer.run_producer_output(
        _ENV,
        mcp_run=lambda env: _mcp_ok(),
        memory_verify=_memory_fresh({}),
        bundle_store=fake_store,
        clock=lambda: next(ticks),
    )

    bundle = captured["bundle"]
    assert bundle["schema"] == "answer-producer-output/v1"
    assert bundle["cases"][0]["claims"]
    assert summary["status"] == "STORED"
    assert summary["case_status"] == "PUBLISHED"
    assert summary["run_id"] == "run_" + "a" * 32
    assert summary["citation_id"] == "cite_" + "e" * 24
    assert summary["claims"] == 1
    assert summary["delivered"] == 1
    assert summary["bundle_version"] == 3
    assert summary["bundle_sha256"] == "f" * 64
    assert summary["trace_complete"] is True
    # Body-free: no bundle structure, claim rows or evidence payloads.
    assert "cases" not in summary
    assert "claims" not in json.dumps(summary).replace('"claims": 1', "")
    assert _EVIDENCE_ID not in json.dumps(summary)


def test_summary_reports_store_unavailable_closed() -> None:
    ticks = iter((100.0, 100.25))
    summary = producer.run_producer_output(
        _ENV,
        mcp_run=lambda env: _mcp_ok(),
        memory_verify=_memory_fresh({}),
        bundle_store=lambda bundle: {
            "stored": False,
            "bundle_version": None,
            "bundle_sha256": None,
        },
        clock=lambda: next(ticks),
    )

    assert summary["status"] == "STORE_UNAVAILABLE"
    assert summary["case_status"] == "PUBLISHED"
    assert summary["bundle_version"] is None
    assert summary["run_id"] == "run_" + "a" * 32


def test_http_route_ignores_body_and_returns_summary() -> None:
    seen: dict[str, object] = {}

    class FakeProducer:
        @staticmethod
        def run_producer_output(env, *, mcp_run, memory_verify, bundle_store):
            seen["env_keys"] = sorted(env)
            seen["has_memory_verify"] = callable(memory_verify)
            seen["has_bundle_store"] = callable(bundle_store)
            seen["mcp_env"] = mcp_run({"APP_TEST": "1"})
            return {"status": "STORED", "case_status": "PUBLISHED"}

    class FakeRoute:
        @staticmethod
        def run_mcp_probe(arguments, *, env):
            assert arguments == {}
            return {"status": "FAKE", "env": dict(env)}

    original_producer_load = app._load_producer_output
    original_route_load = app._load_mcp_route
    original_verify = app._producer_memory_verify
    original_bundle_store = app._producer_bundle_store
    app._PRODUCER_OUTPUT = None
    app._load_producer_output = lambda: FakeProducer
    app._load_mcp_route = lambda: FakeRoute
    app._producer_memory_verify = lambda: (lambda w, q: {"state": "FOUND_FRESH"})
    app._producer_bundle_store = lambda: (lambda bundle: {"stored": True})
    server = ThreadingHTTPServer(("127.0.0.1", 0), app.ProbeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_address[1], timeout=10
        )
        connection.request(
            "POST",
            "/probe/producer-output",
            body=json.dumps({"unexpected": "caller-input-must-be-ignored"}),
            headers={"Content-Type": "application/json"},
        )
        response = connection.getresponse()
        payload = json.loads(response.read().decode("utf-8"))
        connection.close()
    finally:
        server.shutdown()
        server.server_close()
        app._load_producer_output = original_producer_load
        app._load_mcp_route = original_route_load
        app._producer_memory_verify = original_verify
        app._producer_bundle_store = original_bundle_store

    assert response.status == 200
    assert payload == {"status": "STORED", "case_status": "PUBLISHED"}
    assert seen["mcp_env"] == {"status": "FAKE", "env": {"APP_TEST": "1"}}
    assert seen["has_memory_verify"] is True
    assert seen["has_bundle_store"] is True
