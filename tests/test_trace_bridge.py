"""Checks that trace export stays gated and filtered records carry no sentinel.

The sink here is in-process; nothing is written to disk, network or a Databricks
experiment. The sentinel is synthetic and harmless.
"""

from __future__ import annotations

import pytest

from incident_investigation import (
    ContextMode,
    EntrypointRejected,
    ExportRejected,
    InMemoryTraceSink,
    InvestigationEntrypoint,
    NotebookConfig,
    TraceBridgeConfig,
    export_filtered,
    install_span_redactor,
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
    assert SENTINEL not in sink.lines[0]
