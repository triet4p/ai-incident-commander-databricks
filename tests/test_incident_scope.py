"""Checks for the frozen investigation scope and its published hash formula."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from incident_investigation.scope import InvestigationScope, RetrievalEngine


def _scope_mapping(cutoff: str = "2030-04-15T14:20:00Z") -> dict[str, object]:
    """The synthetic scope published with the investigation contract."""
    return {
        "affected_service_id": "checkout-api",
        "batch_id": "batch-demo-01",
        "diagnostic_cutoff_utc": cutoff,
        "environment_id": "prod-eu1",
        "incident_id": "inc-demo-01",
        "investigation_id": "inv-01" if cutoff == "2030-04-15T14:20:00Z" else "inv-02",
        "manifest_version": "retrieval-v1",
        "native_retrieval": False,
        "ranking_config_sha256": "25125830e3fda892dab06af4f00611f608d03ba75819fd4927872ca7770a34d9",
        "retrieval_engine": {
            "config_sha256": "d2b315305842c4242e7e4aabb5bd0c5230ac8c35e25ee4b152fc29b0d03004c6",
            "id": "local-chunk-v1",
            "kind": "LOCAL_CHUNK",
            "schema": "retrieval-engine-v1",
        },
        "retrieval_snapshot_sha256": "38cc50c405d8b01bc2df09fe0389e870f9dfedf43cc327ecd8765115f3d69da6",
        "scope_policy_version": "investigation-scope-v1",
        "service_scope": ["checkout-api", "payments-db"],
        "unit_config_sha256": "a0f86546c29217a0b07321509188beb498f6869cbeb89e2cf6e014a971c6159d",
        "validity_policy": "CURRENT_AT_AS_OF",
        "window_end_utc": "2030-04-15T14:30:00Z",
        "window_start_utc": "2030-04-15T14:00:00Z",
    }


def test_scope_hash_matches_published_example_and_cutoff_change() -> None:
    scope = InvestigationScope.from_mapping(_scope_mapping())
    assert scope.scope_sha256 == (
        "sc1_e83e5a5e3d2835f4914e9b8d7adc058ba55a17614c884aa6a12b09ea773e52df"
    )
    later = InvestigationScope.from_mapping(_scope_mapping("2030-04-15T14:32:00Z"))
    assert later.scope_sha256 == (
        "sc1_bb393bc36f506b8a2d086634dd8ce514722ae2f37c1c361c496096190b8f150d"
    )
    assert scope.mapping()["retrieval_engine"] == {
        "config_sha256": "d2b315305842c4242e7e4aabb5bd0c5230ac8c35e25ee4b152fc29b0d03004c6",
        "id": "local-chunk-v1",
        "kind": "LOCAL_CHUNK",
        "schema": "retrieval-engine-v1",
    }


def test_scope_mapping_uses_zulu_timestamps_and_every_contract_field() -> None:
    scope = InvestigationScope.from_mapping(_scope_mapping())
    mapping = scope.mapping()
    assert mapping["diagnostic_cutoff_utc"] == "2030-04-15T14:20:00Z"
    assert mapping["window_start_utc"] == "2030-04-15T14:00:00Z"
    assert set(mapping) == set(_scope_mapping())


def test_scope_rejects_naive_time_reversed_window_and_unknown_field() -> None:
    naive = _scope_mapping()
    naive["diagnostic_cutoff_utc"] = "2030-04-15T14:20:00"
    with pytest.raises(ValueError, match="offset"):
        InvestigationScope.from_mapping(naive)
    reversed_window = _scope_mapping()
    reversed_window["window_start_utc"] = "2030-04-15T14:35:00Z"
    with pytest.raises(ValueError, match="strictly before"):
        InvestigationScope.from_mapping(reversed_window)
    with pytest.raises(ValueError):
        InvestigationScope.from_mapping({**_scope_mapping(), "cutoff": "extra"})
    with pytest.raises(ValueError):
        InvestigationScope.from_mapping({**_scope_mapping(), "service_scope": []})


def test_scope_rejects_naive_datetime_objects() -> None:
    mapping = _scope_mapping()
    mapping["window_end_utc"] = datetime(2030, 4, 15, 14, 30)
    with pytest.raises(ValueError, match="offset"):
        InvestigationScope.from_mapping(mapping)


def test_retrieval_engine_keeps_fixed_identity_fields() -> None:
    engine = RetrievalEngine.model_validate(
        {
            "schema": "retrieval-engine-v1",
            "kind": "LOCAL_CHUNK",
            "id": "local-chunk-v1",
            "config_sha256": "abc",
        }
    )
    assert engine.mapping()["schema"] == "retrieval-engine-v1"
    assert set(engine.mapping()) == {"config_sha256", "id", "kind", "schema"}


def test_scope_does_not_infer_timezone_from_system_clock() -> None:
    mapping = _scope_mapping()
    mapping["diagnostic_cutoff_utc"] = "2030-04-15T14:20:00+02:00"
    scope = InvestigationScope.from_mapping(mapping)
    assert scope.diagnostic_cutoff_utc == datetime(2030, 4, 15, 12, 20, tzinfo=UTC)
