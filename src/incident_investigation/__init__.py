"""Read-only adapters for an evidence-bounded incident investigation.

This package owns the runtime trust boundary: scope, policy, read-only
dispatch, citation minting and a model-independent tool-calling loop.  Its
adapters perform no model call, network request or workspace write.
"""

from __future__ import annotations

from .citation_gate import (
    CitationCheck,
    CitationFinding,
    Claim,
    FinalAnswer,
    GrantedEvidence,
)
from .context_delivery import (
    ContextCaps,
    ContextDelivery,
    DeliveryLedger,
    DeliveryRejected,
)
from .delivery import (
    DeliveryRecord,
    DeliveryRegistry,
    InMemoryDeliveryRegistry,
    citation_id_for,
    record_from_hit,
)
from .demo_observation_source import (
    DEMO_SYNTHETIC_SENTINEL,
    DemoSourceDisabled,
    DemoSyntheticTimelineSource,
)
from .dispatcher import DispatchResult, ProposedToolCall, ToolDispatcher
from .envelope import Counts, Limits, ReasonCode, TimelineEnvelope, ToolStatus
from .evidence import EvidenceType, SnapshotMetadata, SnapshotState, TimelineObservation
from .gold_query import TimelineFetch, decode_cursor, encode_cursor, render_timeline_sql
from .gold_source import FixtureTimelineSource, SparkTimelineSource, TimelineSource
from .investigation_session import (
    InvestigationSession,
    SessionEvidenceRejected,
    SessionTurn,
)
from .native_candidates import (
    NativeCandidate,
    NativeCandidateSource,
    NativeQueryRequest,
    NativeRejection,
)
from .native_context import (
    ContextMode,
    NativeContextPayload,
    PayloadComparison,
    build_context_payload,
    build_context_payloads,
    compare_context_payloads,
)
from .native_guard import (
    EligibleUnitSet,
    NativeEvidenceGuard,
    NativeGuardResult,
    TrustedUnit,
)
from .native_policy import (
    NativeBranchPolicy,
    NativeReadinessObservation,
    ReadinessResult,
    check_readiness,
)
from .notebook_entrypoint import (
    EntrypointRejected,
    EntrypointSummary,
    InvestigationEntrypoint,
    NotebookConfig,
    TraceState,
    parse_preload_plan_json,
)
from .opencode_go_adapter import OpenCodeGoChatAdapter, UsageObserver
from .probe_proof import (
    ProbeProofContract,
    ProbeProofTracker,
    build_proof_projection,
    observe_runtime_dependencies,
)
from .probe_result import PROBE_RESULT_SCHEMA, build_probe_exit_result
from .responses_agent import (
    MLFLOW_AVAILABLE,
    InvestigationResponsesAgent,
    ResponsesAgentRejected,
)
from .retrieval_evidence import (
    RetrievalCounts,
    RetrievalEnvelope,
    RetrievalHit,
    RetrievalLimits,
    RevisionState,
    UnitReadEnvelope,
    ValidityState,
)
from .retrieval_source import (
    FixtureRetrievalSource,
    NotebookRetrievalSource,
    RetrievalSource,
)
from .retrieval_tool import (
    ArgsRejected,
    SearchEvidenceAdapter,
    SearchQueryArgs,
    SearchReadConfig,
)
from .run_budget import RunBudget
from .runtime_policy import (
    Channel,
    Message,
    TrustedPolicy,
    UntrustedContent,
    build_conversation,
)
from .safe_trace import (
    ExportPermit,
    ExportRejected,
    InMemoryTraceSink,
    TraceInputs,
    TraceRecord,
    TraceRecorder,
    TraceRejected,
    TraceSession,
    TraceSink,
    build_trace_record,
)
from .scope import InvestigationScope
from .smoke_scenarios import (
    AgentInput,
    ComparisonPlan,
    EvidenceRole,
    FollowUpInput,
    PublicCase,
    ScenarioRejected,
    SmokeScenario,
    build_neutral_scenarios,
)
from .timeline_tool import (
    TimelineObservationAdapter,
    TimelineQueryArgs,
    TimelineReadConfig,
)
from .tool_loop import (
    ModelRequest,
    ModelStep,
    ModelStepFailed,
    ModelStepResult,
    PairedToolResult,
    RunResult,
    StopStatus,
    ToolLoop,
)
from .tool_registry import (
    ArgumentRule,
    SchemaRejected,
    ToolRegistry,
    ToolSpec,
    validate_arguments,
)
from .trace_bridge import (
    MlflowExperimentTraceSink,
    TraceBridgeConfig,
    TraceBridgeRejected,
    export_filtered,
    install_approved_mlflow_export,
    install_span_redactor,
    redact_span,
    sentinel_absent,
)
from .unit_reader import UnitReadArgs, UnitReader

__all__ = [
    "MLFLOW_AVAILABLE",
    "PROBE_RESULT_SCHEMA",
    "AgentInput",
    "ArgsRejected",
    "ArgumentRule",
    "Channel",
    "CitationCheck",
    "CitationFinding",
    "Claim",
    "ComparisonPlan",
    "ContextCaps",
    "ContextDelivery",
    "ContextMode",
    "Counts",
    "DeliveryLedger",
    "DeliveryRecord",
    "DeliveryRegistry",
    "DeliveryRejected",
    "DEMO_SYNTHETIC_SENTINEL",
    "DemoSourceDisabled",
    "DemoSyntheticTimelineSource",
    "DispatchResult",
    "EligibleUnitSet",
    "EntrypointRejected",
    "EntrypointSummary",
    "EvidenceRole",
    "EvidenceType",
    "ExportPermit",
    "ExportRejected",
    "FinalAnswer",
    "FixtureRetrievalSource",
    "FixtureTimelineSource",
    "FollowUpInput",
    "GrantedEvidence",
    "InMemoryDeliveryRegistry",
    "InMemoryTraceSink",
    "InvestigationEntrypoint",
    "InvestigationResponsesAgent",
    "InvestigationScope",
    "InvestigationSession",
    "Limits",
    "Message",
    "ModelRequest",
    "ModelStep",
    "ModelStepFailed",
    "ModelStepResult",
    "NativeBranchPolicy",
    "NativeCandidate",
    "NativeCandidateSource",
    "NativeContextPayload",
    "NativeEvidenceGuard",
    "NativeGuardResult",
    "NativeQueryRequest",
    "NativeReadinessObservation",
    "NativeRejection",
    "NotebookConfig",
    "NotebookRetrievalSource",
    "OpenCodeGoChatAdapter",
    "PairedToolResult",
    "PayloadComparison",
    "ProposedToolCall",
    "PublicCase",
    "ReadinessResult",
    "ReasonCode",
    "ResponsesAgentRejected",
    "RetrievalCounts",
    "RetrievalEnvelope",
    "RetrievalHit",
    "RetrievalLimits",
    "RetrievalSource",
    "RevisionState",
    "RunBudget",
    "RunResult",
    "ScenarioRejected",
    "SchemaRejected",
    "SearchEvidenceAdapter",
    "SearchQueryArgs",
    "SearchReadConfig",
    "SessionEvidenceRejected",
    "SessionTurn",
    "SmokeScenario",
    "SnapshotMetadata",
    "SnapshotState",
    "SparkTimelineSource",
    "StopStatus",
    "TimelineEnvelope",
    "TimelineFetch",
    "TimelineObservation",
    "TimelineObservationAdapter",
    "TimelineQueryArgs",
    "TimelineReadConfig",
    "TimelineSource",
    "ToolDispatcher",
    "ToolLoop",
    "ToolRegistry",
    "ToolSpec",
    "ToolStatus",
    "install_approved_mlflow_export",
    "MlflowExperimentTraceSink",
    "TraceBridgeConfig",
    "TraceBridgeRejected",
    "TraceInputs",
    "TraceRecord",
    "TraceRecorder",
    "TraceRejected",
    "TraceSession",
    "TraceSink",
    "TraceState",
    "TrustedPolicy",
    "TrustedUnit",
    "UnitReadArgs",
    "UnitReadEnvelope",
    "UnitReader",
    "UntrustedContent",
    "UsageObserver",
    "ValidityState",
    "build_context_payload",
    "build_context_payloads",
    "build_conversation",
    "build_neutral_scenarios",
    "build_probe_exit_result",
    "ProbeProofContract",
    "ProbeProofTracker",
    "build_proof_projection",
    "observe_runtime_dependencies",
    "build_trace_record",
    "check_readiness",
    "citation_id_for",
    "compare_context_payloads",
    "decode_cursor",
    "encode_cursor",
    "export_filtered",
    "install_span_redactor",
    "parse_preload_plan_json",
    "record_from_hit",
    "redact_span",
    "render_timeline_sql",
    "sentinel_absent",
    "validate_arguments",
]
