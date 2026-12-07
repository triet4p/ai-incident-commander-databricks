"""Fail-closed MLflow bridge for allowlisted investigation traces.

The MLflow span processor strips SDK payloads before export. The separate T10
projection remains the only source of investigation call/evidence linkage.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .safe_trace import ExportPermit, ExportRejected, TraceRecord, TraceSink

_REDACTED = "[REDACTED]"
_SAFE_EXPERIMENT_ID = re.compile(r"[1-9][0-9]{0,19}\Z")
_SINK_TOKEN = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")
_MLFLOW_REQUEST_ID_ATTRIBUTE = "mlflow.traceRequestId"
APPROVED_TRACE_EXPERIMENT_ID = "3151670112221752"

_READY_EXPORT_SINK_ID: str | None = None


def mlflow_export_ready_for(sink_id: str) -> bool:
    """Whether this process installed the filter for this exact MLflow sink."""
    return _READY_EXPORT_SINK_ID == sink_id



class TraceBridgeRejected(ValueError):
    """A fixed reason for refusing to configure or export a trace."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class TraceBridgeConfig:
    """Operator-owned switch; every enabling flag defaults to denying."""

    enabled: bool = False
    sink_id: str = ""
    autolog_disabled: bool = False
    raw_dump_disabled: bool = False
    experiment_id: str = ""

    def permit(self) -> ExportPermit | None:
        """Return an explicit permit only when all confirmations are present."""
        if not (
            self.enabled
            and self.autolog_disabled
            and self.raw_dump_disabled
            and _SINK_TOKEN.fullmatch(self.sink_id) is not None
        ):
            return None
        return ExportPermit(
            sink_id=self.sink_id,
            runtime_approved=True,
            sdk_autolog_disabled=True,
            debug_raw_dump_disabled=True,
        )

    def experiment_is_bound(self) -> bool:
        """Allow only the owner-approved experiment and matching sink token."""
        return (
            self.experiment_id == APPROVED_TRACE_EXPERIMENT_ID
            and self.sink_id == f"mlflow-experiment:{self.experiment_id}"
        )


def _clear_mutable_collection(value: object, *, code: str) -> None:
    clear = getattr(value, "clear", None)
    if not callable(clear):
        raise TraceBridgeRejected(code)
    clear()

def _clear_otel_collection(raw_span: Any, name: str, *, code: str) -> None:
    collection = getattr(raw_span, name)
    clear = getattr(collection, "clear", None)
    if callable(clear):
        clear()
        return
    try:
        # OpenTelemetry's SDK BoundedList is read-only through its public API.
        setattr(raw_span, name, [])
    except Exception:
        raise TraceBridgeRejected(code) from None
    if type(getattr(raw_span, name)) is not list or getattr(raw_span, name):
        raise TraceBridgeRejected(code)


def redact_span(span: Any) -> None:
    """Remove untrusted content while retaining the SDK-derived trace ID.

    MLflow requires its request ID to deserialize a span. Derive that value
    from the SDK span context, never from the mutable attributes map. Events
    expose copies, so clear the underlying OpenTelemetry collections and
    MLflow sidecars too. Fail closed if the SDK shape cannot be sanitized.
    """
    try:
        raw_span = span._span
        request_id = getattr(span, "_trace_id", None)
        if not isinstance(request_id, str) or not request_id:
            raise TraceBridgeRejected("SPAN_REQUEST_ID_INVALID")
        _clear_mutable_collection(raw_span._attributes, code="SPAN_ATTRIBUTES_UNFILTERABLE")
        span.set_attribute(_MLFLOW_REQUEST_ID_ATTRIBUTE, request_id)
        span.set_inputs(_REDACTED)
        span.set_outputs(_REDACTED)
        _clear_otel_collection(raw_span, "_events", code="SPAN_EVENTS_UNFILTERABLE")
        _clear_otel_collection(raw_span, "_links", code="SPAN_LINKS_UNFILTERABLE")
        _clear_mutable_collection(span._attachments, code="SPAN_ATTACHMENTS_UNFILTERABLE")
        _clear_mutable_collection(span._links, code="SPAN_LINKS_UNFILTERABLE")
        raw_span.update_name("filtered_span")
        current_status = raw_span.status
        description = "TRACE_ERROR" if current_status.status_code.name == "ERROR" else ""
        raw_span._status = type(current_status)(
            status_code=current_status.status_code,
            description=description,
        )
        if raw_span.status.description != description:
            raise TraceBridgeRejected("SPAN_STATUS_UNFILTERABLE")
    except TraceBridgeRejected:
        raise
    except Exception:
        # SDK errors can embed the original payload; never propagate their text.
        raise TraceBridgeRejected("SPAN_FILTER_FAILED") from None


def install_span_redactor(config: TraceBridgeConfig) -> bool:
    """Filter spans, select the approved experiment, then enable tracing."""
    global _READY_EXPORT_SINK_ID
    _READY_EXPORT_SINK_ID = None
    permit = config.permit()
    if permit is not None and not config.experiment_is_bound():
        raise TraceBridgeRejected("EXPERIMENT_NOT_APPROVED")
    try:
        import mlflow
    except ImportError as error:
        if permit is None:
            return False
        raise TraceBridgeRejected("MLFLOW_UNAVAILABLE") from error

    try:
        # Disable first: a setup failure cannot leave raw spans on a default sink.
        mlflow.tracing.disable()
    except Exception:
        raise TraceBridgeRejected("TRACE_EXPORT_SETUP_FAILED") from None
    if permit is None:
        return False

    try:
        mlflow.tracing.configure(span_processors=[redact_span])
        mlflow.set_experiment(experiment_id=config.experiment_id)
        mlflow.tracing.enable()
    except Exception:
        try:
            mlflow.tracing.disable()
        except Exception:
            pass
        raise TraceBridgeRejected("TRACE_EXPORT_SETUP_FAILED") from None
    _READY_EXPORT_SINK_ID = config.sink_id
    return True


def install_approved_mlflow_export(
    *, sink_id: str, sdk_logging_disabled: bool, raw_dump_disabled: bool
) -> TraceBridgeConfig:
    """Build and install the owner-approved export configuration."""
    config = TraceBridgeConfig(
        enabled=True,
        sink_id=sink_id,
        experiment_id=APPROVED_TRACE_EXPERIMENT_ID,
        autolog_disabled=sdk_logging_disabled,
        raw_dump_disabled=raw_dump_disabled,
    )
    if not install_span_redactor(config):
        raise TraceBridgeRejected("TRACE_EXPORT_NOT_APPROVED")
    return config


class MlflowExperimentTraceSink:
    """Store one filtered T10 projection as an artifact in an active MLflow run."""

    def __init__(self, experiment_id: str) -> None:
        if experiment_id != APPROVED_TRACE_EXPERIMENT_ID:
            raise TraceBridgeRejected("EXPERIMENT_NOT_APPROVED")
        self._experiment_id = experiment_id
        self.sink_id = f"mlflow-experiment:{experiment_id}"

    def write(self, line: str) -> None:
        """Log only to a caller-owned run in the configured experiment."""
        try:
            import mlflow
        except ImportError as error:
            raise TraceBridgeRejected("MLFLOW_UNAVAILABLE") from error

        try:
            run = mlflow.active_run()
            if run is None or run.info.experiment_id != self._experiment_id:
                raise ExportRejected("EXPERIMENT_MISMATCH")
            mlflow.log_text(
                line,
                "investigation-trace.json",
                run_id=run.info.run_id,
            )
        except ExportRejected:
            raise
        except Exception:
            # SDK diagnostics may contain artifact or request details.
            raise TraceBridgeRejected("TRACE_ARTIFACT_WRITE_FAILED") from None


def export_filtered(
    record: TraceRecord, *, config: TraceBridgeConfig, sink: TraceSink
) -> None:
    """Write the allowlisted T10 JSON, retaining its verified linkage edges."""
    permit = config.permit()
    if permit is None or not permit.allows(sink):
        raise ExportRejected("SINK_NOT_APPROVED")
    sink.write(record.to_json())


def sentinel_absent(record: TraceRecord, sentinels: Mapping[str, str]) -> bool:
    """Check a serialized, allowlisted record without sending it anywhere."""
    text = record.to_json()
    return all(value not in text for value in sentinels.values())
