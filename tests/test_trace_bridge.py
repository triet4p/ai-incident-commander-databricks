"""Checks that trace export stays gated and filtered records carry no sentinel.

The sink here is in-process; nothing is written to disk, network or a Databricks
experiment. The sentinel is synthetic and harmless.
"""

from __future__ import annotations

import json

from types import SimpleNamespace

import pytest

from incident_investigation import (
    ContextMode,
    EntrypointRejected,
    ExportRejected,
    InMemoryTraceSink,
    InvestigationEntrypoint,
    MlflowExperimentTraceSink,
    NotebookConfig,
    TraceBridgeConfig,
    TraceBridgeRejected,
    export_filtered,
    install_span_redactor,
    redact_span,
    sentinel_absent,
)
from tests._investigation_fixtures import (
    SENTINEL,
    ScriptedModel,
    cited_answer,
    config_values,
    dispatcher,
    propose,
)


def _record() -> object:
    values = config_values()
    config = NotebookConfig(
        scope=values["scope"],  # type: ignore[arg-type]
        strategy=ContextMode.ON_DEMAND,
        budget=values["budget"],  # type: ignore[arg-type]
        run_id=str(values["run_id"]),
        model_adapter_config_id=str(values["model_adapter_config_id"]),
        secret_scope=str(values["secret_scope"]),
        secret_key=str(values["secret_key"]),
        probe_enabled=True,
    )
    entrypoint = InvestigationEntrypoint(
        config=config,
        dispatcher=dispatcher(current_scope=config.scope),
        model=ScriptedModel([propose(), cited_answer()]),
    )
    entrypoint.ask(f"{SENTINEL} What can be observed?")
    return entrypoint.project_trace()



def test_span_processor_removes_every_untrusted_sdk_surface() -> None:
    sdk_trace_id = "sdk-context-trace-id"

    class RawSpan:
        def __init__(self) -> None:
            self._attributes = {
                "custom": f"{SENTINEL}-attribute",
                "mlflow.spanInputs": f"{SENTINEL}-autolog",
                "mlflow.traceRequestId": f"{SENTINEL}-forged-request-id",
            }
            self._events = [
                SimpleNamespace(
                    name=f"{SENTINEL}-event",
                    attributes={"exception.message": f"{SENTINEL}-exception"},
                )
            ]
            self._links = [SimpleNamespace(attributes={"link": f"{SENTINEL}-link"})]
            self.name = f"{SENTINEL}-name"
            self._status = SimpleNamespace(
                status_code=SimpleNamespace(name="ERROR"),
                description=f"{SENTINEL}-diagnostic",
            )

        @property
        def status(self) -> object:
            return self._status

        def update_name(self, name: str) -> None:
            self.name = name

    class Span:
        _trace_id = sdk_trace_id

        def __init__(self) -> None:
            self._span = RawSpan()
            self.inputs = f"{SENTINEL}-input"
            self.outputs = f"{SENTINEL}-output"
            self._attachments = {"attachment": f"{SENTINEL}-attachment"}
            self._links = [
                SimpleNamespace(attributes={"tag": f"{SENTINEL}-span-link"})
            ]

        def set_inputs(self, value: object) -> None:
            self.inputs = value
            self._span._attributes["mlflow.spanInputs"] = value

        def set_outputs(self, value: object) -> None:
            self.outputs = value
            self._span._attributes["mlflow.spanOutputs"] = value

        def set_attribute(self, key: str, value: str) -> None:
            self._span._attributes[key] = value

    span = Span()
    redact_span(span)
    surfaces = repr(
        (
            span.inputs,
            span.outputs,
            span._span.name,
            span._span._attributes,
            span._span._events,
            span._span._links,
            span._attachments,
            span._links,
            span._span.status,
        )
    )
    assert SENTINEL not in surfaces
    assert span.inputs == "[REDACTED]"
    assert span.outputs == "[REDACTED]"
    assert span._span.name == "filtered_span"
    assert span._span._attributes == {
        "mlflow.traceRequestId": sdk_trace_id,
        "mlflow.spanInputs": "[REDACTED]",
        "mlflow.spanOutputs": "[REDACTED]",
    }
    assert span._span._events == []
    assert span._span._links == []
    assert span._attachments == {}
    assert span._links == []
    assert span._span.status.description == "TRACE_ERROR"


def test_real_mlflow_callback_serializes_and_deserializes_with_sdk_id() -> None:
    mlflow = pytest.importorskip("mlflow")
    from mlflow.entities.span import LiveSpan, Span as MlflowSpan
    from mlflow.tracing.utils.processor import apply_span_processors
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.trace import Link, SpanContext, Status, StatusCode

    provider = TracerProvider()
    tracer = provider.get_tracer("trace-bridge-test")
    otel_span = tracer.start_span(
        "unsafe span",
        links=[
            Link(
                SpanContext(trace_id=0x1234, span_id=0x5678, is_remote=True),
                attributes={"private": f"{SENTINEL}-link"},
            )
        ],
    )
    live_span = LiveSpan(otel_span, trace_id="sdk-generated-request-id")
    live_span.set_inputs({"prompt": f"{SENTINEL}-input"})
    live_span.set_outputs({"answer": f"{SENTINEL}-output"})
    live_span.set_attribute("custom", f"{SENTINEL}-attribute")
    live_span.set_attribute("mlflow.traceRequestId", f"{SENTINEL}-forged-id")
    otel_span.add_event(
        f"{SENTINEL}-event",
        attributes={"exception.message": f"{SENTINEL}-exception"},
    )
    otel_span.set_status(Status(StatusCode.ERROR, f"{SENTINEL}-status"))
    expected_request_id = live_span._trace_id
    with mlflow.tracing.configure(span_processors=[redact_span]):
        apply_span_processors(live_span)
    serialized = live_span.to_dict()
    decoded = MlflowSpan.from_dict(serialized)
    otel_span.end()

    assert decoded.trace_id == expected_request_id
    assert decoded.inputs == "[REDACTED]"
    assert decoded.outputs == "[REDACTED]"
    assert decoded.attributes == {
        "mlflow.traceRequestId": expected_request_id,
        "mlflow.spanInputs": "[REDACTED]",
        "mlflow.spanOutputs": "[REDACTED]",
    }
    assert decoded.events == []
    assert decoded.links == []
    assert decoded.name == "filtered_span"
    assert decoded.status.description == "TRACE_ERROR"
    assert SENTINEL not in repr(serialized)
    assert SENTINEL not in repr(decoded.to_dict())


def test_span_processor_fails_closed_when_sdk_request_id_is_unavailable() -> None:
    class Span:
        _span = SimpleNamespace()

        def set_inputs(self, value: object) -> None:
            pass

        def set_outputs(self, value: object) -> None:
            pass

    with pytest.raises(TraceBridgeRejected) as caught:
        redact_span(Span())
    assert caught.value.code == "SPAN_REQUEST_ID_INVALID"


def test_span_processor_fails_closed_when_sdk_events_cannot_be_cleared() -> None:
    class RawSpan:
        _attributes: dict[str, str] = {}

        @property
        def _events(self) -> tuple[object, ...]:
            return ()

        def update_name(self, name: str) -> None:
            raise AssertionError("unreachable")

    class Span:
        _trace_id = "sdk-context-trace-id"
        _span = RawSpan()
        _attachments: dict[str, str] = {}
        _links: list[object] = []

        def set_inputs(self, value: object) -> None:
            pass

        def set_outputs(self, value: object) -> None:
            pass

        def set_attribute(self, key: str, value: str) -> None:
            self._span._attributes[key] = value

    with pytest.raises(TraceBridgeRejected) as caught:
        redact_span(Span())
    assert caught.value.code == "SPAN_EVENTS_UNFILTERABLE"




def test_span_export_selects_experiment_only_after_processor_install(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    tracing = SimpleNamespace(
        disable=lambda: calls.append("disable"),
        configure=lambda **kwargs: calls.append(
            "configure" if kwargs["span_processors"] == [redact_span] else "bad-filter"
        ),
        enable=lambda: calls.append("enable"),
    )
    fake_mlflow = SimpleNamespace(
        tracing=tracing,
        set_experiment=lambda **kwargs: calls.append(
            f"experiment:{kwargs['experiment_id']}"
        ),
    )
    monkeypatch.setitem(__import__("sys").modules, "mlflow", fake_mlflow)
    config = TraceBridgeConfig(
        enabled=True,
        sink_id="mlflow-experiment:3151670112221752",
        autolog_disabled=True,
        raw_dump_disabled=True,
        experiment_id="3151670112221752",
    )
    assert install_span_redactor(config)
    assert calls == [
        "disable",
        "configure",
        "experiment:3151670112221752",
        "enable",
    ]


def test_span_export_rejects_unbound_experiment_without_enabling_mlflow() -> None:
    config = TraceBridgeConfig(
        enabled=True,
        sink_id="mlflow-experiment:3151670112221752",
        autolog_disabled=True,
        raw_dump_disabled=True,
        experiment_id="3151670112221753",
    )
    with pytest.raises(TraceBridgeRejected) as caught:
        install_span_redactor(config)
    assert caught.value.code == "EXPERIMENT_NOT_APPROVED"


def test_mlflow_artifact_sink_preserves_only_projected_trace_links(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    logged: list[tuple[str, str, str]] = []
    run = SimpleNamespace(
        info=SimpleNamespace(
            experiment_id="3151670112221752",
            run_id="run-123",
        )
    )
    fake_mlflow = SimpleNamespace(
        active_run=lambda: run,
        log_text=lambda text, artifact_file, run_id: logged.append(
            (text, artifact_file, run_id)
        ),
    )
    monkeypatch.setitem(__import__("sys").modules, "mlflow", fake_mlflow)

    record = _record()
    sink = MlflowExperimentTraceSink("3151670112221752")
    config = TraceBridgeConfig(
        enabled=True,
        sink_id=sink.sink_id,
        autolog_disabled=True,
        raw_dump_disabled=True,
    )
    export_filtered(record, config=config, sink=sink)  # type: ignore[arg-type]

    assert len(logged) == 1
    payload, artifact_file, run_id = logged[0]
    assert artifact_file == "investigation-trace.json"
    assert run_id == "run-123"
    assert SENTINEL not in payload
    link_kinds = {link["kind"] for link in json.loads(payload)["links"]}
    assert {"TURN_CALL", "CALL_RESULT", "RESULT_EVIDENCE", "EVIDENCE_CITATION"} <= link_kinds


def test_mlflow_artifact_sink_rejects_a_run_from_another_experiment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_mlflow = SimpleNamespace(
        active_run=lambda: SimpleNamespace(
            info=SimpleNamespace(experiment_id="3151670112221753", run_id="run-123")
        )
    )
    monkeypatch.setitem(__import__("sys").modules, "mlflow", fake_mlflow)
    sink = MlflowExperimentTraceSink("3151670112221752")
    with pytest.raises(ExportRejected) as caught:
        sink.write('{"safe":"projection"}')
    assert caught.value.args[0] == "EXPERIMENT_MISMATCH"

def test_bridge_installs_nothing_without_an_approved_config() -> None:
    assert install_span_redactor(TraceBridgeConfig()) is False
    with pytest.raises(EntrypointRejected):
        NotebookConfig(
            scope=config_values()["scope"],  # type: ignore[arg-type]
            strategy=ContextMode.ON_DEMAND,
            budget=config_values()["budget"],  # type: ignore[arg-type]
            run_id="run-probe-01",
            model_adapter_config_id="adapter-demo-01",
            secret_scope="approved-scope",
            secret_key="approved-key",
            trace_export_approved=True,
        )


def test_sentinel_is_absent_from_the_projected_record() -> None:
    record = _record()
    assert sentinel_absent(record, {"question": SENTINEL})  # type: ignore[arg-type]


def test_export_requires_a_permit_and_writes_only_the_filtered_json() -> None:
    record = _record()
    sink = InMemoryTraceSink()
    with pytest.raises(ExportRejected) as caught:
        export_filtered(record, config=TraceBridgeConfig(), sink=sink)  # type: ignore[arg-type]
    assert caught.value.args[0] == "SINK_NOT_APPROVED"
    assert sink.lines == ()

    approved = TraceBridgeConfig(
        enabled=True,
        sink_id=sink.sink_id,
        autolog_disabled=True,
        raw_dump_disabled=True,
    )
    export_filtered(record, config=approved, sink=sink)  # type: ignore[arg-type]
    assert len(sink.lines) == 1
    assert sink.lines[0] == record.to_json()  # type: ignore[attr-defined]
    payload = json.loads(sink.lines[0])
    link_kinds = {link["kind"] for link in payload["links"]}
    assert {"TURN_CALL", "CALL_RESULT", "RESULT_EVIDENCE", "EVIDENCE_CITATION"} <= link_kinds
    assert SENTINEL not in sink.lines[0]
