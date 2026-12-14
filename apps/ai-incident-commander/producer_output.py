"""Claim-level producer output composed at delivery time.

One bounded producer run proves the export path end to end inside the app:

- the managed-MCP leg reuses the closed route probe (pinned Gold timeline
  slice, row validated against the same pins) and is the only source of a
  granted citation;
- the memory leg appends a checkpoint built from exactly the evidence the
  MCP leg just delivered, then resumes it with the same presented pins and
  references, so a fresh classification verifies that delivery against the
  bound Lakebase store in the same run;
- the composer shapes both legs into the locked producer schema
  (``answer-producer-output/v1``): one fact claim per delivered evidence
  item, citing the citation actually granted in this run.

The endpoint takes no caller input: every pin is a constant here or in the
route module, and a rejected MCP leg yields an empty, citation-free case.
The composed bundle carries identifiers and hashes only (the MCP row
projection already strips observation text and measurements), plus a
``trace_event`` whose join fields appear verbatim on both sides of any
later readback. The bundle itself is persisted to the app-owned Lakebase
store by the injected bundle leg; the HTTP response is a body-free summary
(counts, join keys, hashes, memory state) and never carries bundle bytes.
Placing the bundle into the scorer zone is a separate trusted-setup step
that reads the stored row server-side; this module never writes to a
volume and never sees labels.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

# Case-D pins. Values mirror the route module's PINNED_SLICE (validated
# server-side on every returned row) plus the retrieval snapshot pinned by
# the memory checkpoints written for this case. A caller cannot move them.
INCIDENT_ID = "incident-5241db878f60ca5dc457b525"
ENVIRONMENT_ID = "synthetic-production"
SERVICE_ID = "checkout-api"
BATCH_ID = "batch-53eee30947ff7e5efef6a515"
SNAPSHOT_SHA256 = "e527a26a74f765e72a6db7e864d20dc508f232fbe7ec7212b1a7bcbd34169ba1"
CUTOFF_UTC = "2030-04-15T14:20:00Z"
WINDOW_START_UTC = "2030-04-15T13:45:00Z"
WINDOW_END_EXCLUSIVE_UTC = "2030-04-15T14:30:00Z"

PRODUCER_SCHEMA = "answer-producer-output/v1"
SPLIT = "dev"

# An evidence item may become a delivered key / claim only when every field
# the memory checkpoint and the citation shape need is present and closed.
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_KIND = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")

McpRun = Callable[[Mapping[str, str]], Mapping[str, object]]
MemoryVerify = Callable[[Mapping[str, object], Mapping[str, object]], Mapping[str, object]]
BundleStore = Callable[[Mapping[str, object]], Mapping[str, object]]


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def compose_bundle(
    env: Mapping[str, str],
    *,
    mcp_run: McpRun,
    memory_verify: MemoryVerify,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Compose one producer bundle from a live MCP delivery + memory verify.

    ``mcp_run`` performs the closed route probe; ``memory_verify`` receives
    the checkpoint write payload and the resume query built from the MCP
    delivery and returns their closed status labels. Both legs are injected
    so tests never touch a credential, a network, or project data.
    """
    started = clock()
    started_at_utc = _utc_now()
    mcp = mcp_run(env)
    run_id = _text(mcp.get("run_id"))
    mcp_call_id = mcp.get("mcp_call_id") if isinstance(mcp.get("mcp_call_id"), str) else None

    claims: list[dict[str, object]] = []
    grants: dict[str, object] = {}
    delivered: list[str] = []
    memory_state = "NOT_RUN"
    checkpoint_id: str | None = None
    citation_id: str | None = None
    ref_id: str | None = None
    evidence_id: str | None = None
    status = "TRANSPORT_FAILED"

    citation = mcp.get("citation")
    reference = mcp.get("reference")
    published = mcp.get("result")
    if (
        mcp.get("status") == "OK"
        and isinstance(citation, Mapping)
        and isinstance(reference, Mapping)
        and isinstance(published, Mapping)
    ):
        candidate_key = _text(published.get("evidence_id"))
        candidate_kind = _text(published.get("evidence_type"))
        candidate_sha = _text(published.get("payload_sha256"))
        candidate_pointer = _text(reference.get("source_pointer"))
        candidate_citation = _text(citation.get("citation_id"))
        candidate_ref = _text(reference.get("ref_id"))
        if (
            _ID.fullmatch(candidate_key)
            and _KIND.fullmatch(candidate_kind)
            and _HEX64.fullmatch(candidate_sha)
            and candidate_pointer
            and candidate_citation
            and candidate_ref
        ):
            evidence_id = candidate_key
            citation_id = candidate_citation
            ref_id = candidate_ref
            evidence_ref = {
                "evidence_key": candidate_key,
                "evidence_kind": candidate_kind,
                "content_sha256": candidate_sha,
                "source_pointer": candidate_pointer,
            }
            write_payload = {
                "session_id": f"producer-{run_id}",
                "incident_id": INCIDENT_ID,
                "affected_service_id": SERVICE_ID,
                "batch_id": BATCH_ID,
                "retrieval_snapshot_sha256": SNAPSHOT_SHA256,
                "evidence_refs": [evidence_ref],
            }
            resume_query = {
                "incident_id": INCIDENT_ID,
                "affected_service_id": SERVICE_ID,
                "batch_id": BATCH_ID,
                "retrieval_snapshot_sha256": SNAPSHOT_SHA256,
                "evidence_refs": f"{candidate_key}:{candidate_sha}",
            }
            verified = memory_verify(write_payload, resume_query)
            memory_state = _text(verified.get("state")) or "STORE_UNAVAILABLE"
            checkpoint_id = (
                verified.get("checkpoint_id")
                if isinstance(verified.get("checkpoint_id"), str)
                else None
            )
            claims = [
                {
                    "claim_id": f"claim_{candidate_key}",
                    "section": "TIMELINE",
                    "citations": [
                        {
                            "citation_id": candidate_citation,
                            "evidence_key": candidate_key,
                        }
                    ],
                }
            ]
            grants = {candidate_citation: candidate_key}
            delivered = [candidate_key]
            status = "PUBLISHED"

    duration_ms = round((clock() - started) * 1000)
    trace_complete = status == "PUBLISHED" and memory_state == "FOUND_FRESH"
    pins: dict[str, object] = {
        "incident_id": INCIDENT_ID,
        "environment_id": ENVIRONMENT_ID,
        "service_id": SERVICE_ID,
        "batch_id": BATCH_ID,
        "snapshot_sha256": SNAPSHOT_SHA256,
        "cutoff_utc": CUTOFF_UTC,
        "window_start_utc": WINDOW_START_UTC,
        "window_end_exclusive_utc": WINDOW_END_EXCLUSIVE_UTC,
        "run_id": run_id or None,
        "mcp_call_id": mcp_call_id,
        "memory_state": memory_state,
        "memory_checkpoint_id": checkpoint_id,
    }
    trace_event = {
        "kind": "PRODUCER_OUTPUT",
        "run_id": run_id or None,
        "mcp_call_id": mcp_call_id,
        "citation_id": citation_id,
        "ref_id": ref_id,
        "evidence_id": evidence_id,
        "memory_state": memory_state,
        "memory_checkpoint_id": checkpoint_id,
        "started_at_utc": started_at_utc,
        "finished_at_utc": _utc_now(),
        "duration_ms": duration_ms,
        "tool_calls": 1,
        "app_config_version": _text(env.get("APP_CONFIG_VERSION")) or None,
        "join_fields": ("run_id", "mcp_call_id", "citation_id", "ref_id"),
    }
    case = {
        "case_id": INCIDENT_ID,
        "split": SPLIT,
        "status": status,
        "pins": pins,
        "claims": claims,
        "grants": grants,
        "delivered_evidence_keys": delivered,
        "trace_complete": trace_complete,
        "gap_claim_present": False,
        "metrics": {"end_to_end_ms": duration_ms, "tool_calls": 1},
        "trace_event": trace_event,
    }
    return {"schema": PRODUCER_SCHEMA, "split": SPLIT, "cases": [case]}


def run_producer_output(
    env: Mapping[str, str],
    *,
    mcp_run: McpRun,
    memory_verify: MemoryVerify,
    bundle_store: BundleStore,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Compose, persist, and summarize one producer run.

    The bundle goes only to ``bundle_store`` (the app-owned Lakebase
    table); the returned summary carries counts, join keys and hashes --
    never bundle bytes, claim rows or evidence payloads. A store failure
    is reported as a closed status while the composed case status and
    join keys remain visible for diagnosis.
    """
    bundle = compose_bundle(
        env, mcp_run=mcp_run, memory_verify=memory_verify, clock=clock
    )
    case = bundle["cases"][0]
    pins = case["pins"]
    trace_event = case["trace_event"]
    stored = bundle_store(bundle)
    summary: dict[str, object] = {
        "status": "STORED" if stored.get("stored") is True else "STORE_UNAVAILABLE",
        "case_status": case["status"],
        "run_id": pins["run_id"],
        "mcp_call_id": pins["mcp_call_id"],
        "citation_id": trace_event["citation_id"],
        "claims": len(case["claims"]),
        "delivered": len(case["delivered_evidence_keys"]),
        "memory_state": pins["memory_state"],
        "trace_complete": case["trace_complete"],
        "bundle_version": stored.get("bundle_version"),
        "bundle_sha256": stored.get("bundle_sha256"),
        "metrics": case["metrics"],
        "observed_at": _utc_now(),
    }
    return summary
