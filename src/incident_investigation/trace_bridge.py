"""Optional, fail-closed bridge from the allowlisted T10 record to a sink.

No sink is approved in this sprint.  Therefore this module never installs an
exporter, never calls MLflow tracing and never writes a record unless a runtime
explicitly supplies both an approved permit and a matching sink.  The span
processor is prepared from the documented client-side masking API so the
sentinel check can be run locally *before* any export is considered.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .safe_trace import ExportPermit, ExportRejected, TraceRecord, TraceSink

_REDACTED = "[REDACTED]"
_RAW_ATTRIBUTE_KEYS = (
    "mlflow.spanInputs",
    "mlflow.spanOutputs",
    "mlflow.trace.intermediate_outputs",
    "mlflow.chat.tools",
    "mlflow.linkedPrompts",
    "mlflow.llm.cost",
)
_SINK_TOKEN = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]{0,127}\Z")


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


def redact_span(span: Any) -> None:
    """Client-side processor: replace raw payloads before any export.

    Only keys are inspected; no attribute value, event body or exception text
    is ever copied or logged.  Custom attributes and events outside this small
    list are a residual gap, which is why export stays off without an approved
    sink whose behaviour has been checked separately.
    """
    span.set_inputs(_REDACTED)
    span.set_outputs(_REDACTED)
    attributes: object = getattr(span, "attributes", None)
    if isinstance(attributes, Mapping):
        for key in attributes:
            if key in _RAW_ATTRIBUTE_KEYS:
                span.set_attribute(key, _REDACTED)


def install_span_redactor(config: TraceBridgeConfig) -> bool:
    """Install the processor only for an explicitly approved configuration."""
    permit = config.permit()
    if permit is None:
        return False
    try:
        import mlflow
    except ImportError as error:
        raise TraceBridgeRejected("MLFLOW_UNAVAILABLE") from error
    mlflow.tracing.configure(span_processors=[redact_span])
    return True


def export_filtered(
    record: TraceRecord, *, config: TraceBridgeConfig, sink: TraceSink
) -> None:
    """Write an already-filtered JSON line, and nothing else, to a named sink."""
    permit = config.permit()
    if permit is None or not permit.allows(sink):
        raise ExportRejected("SINK_NOT_APPROVED")
    sink.write(record.to_json())


def sentinel_absent(record: TraceRecord, sentinels: Mapping[str, str]) -> bool:
    """Check a serialized, allowlisted record without sending it anywhere."""
    text = record.to_json()
    return all(value not in text for value in sentinels.values())
