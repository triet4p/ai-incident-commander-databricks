from __future__ import annotations

import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

import pytest

from synthetic_incidents.config import GeneratorConfig
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.serialization import canonical_json
from synthetic_incidents.staged_fixture import (
    MAX_STAGED_FILE_BYTES,
    StagedFile,
    StagedFixtureError,
    read_staged_fixture,
    staged_fixture_root,
    validate_batch_id,
    validate_staged_fixture_root,
    write_staged_fixture,
)


class LocalFiles:
    """Filesystem view matching the notebook ``StagedFiles`` protocol."""

    def list(self, directory: str) -> tuple[StagedFile, ...]:
        return tuple(
            StagedFile(
                name=entry.name,
                path=str(entry),
                size_bytes=entry.stat().st_size,
                is_directory=entry.is_dir(),
            )
            for entry in Path(directory).iterdir()
        )

    def read_bytes(self, path: str, size_bytes: int) -> bytes:
        content = Path(path).read_bytes()
        return content[:size_bytes]


def _dataset(*, scenario: str = "walkthrough-b", seed: int = 720713):
    return generate_dataset(
        GeneratorConfig(
            scenario=scenario,
            seed=seed,
            scenario_clock_utc="2030-04-15T14:20:00Z",
            traffic_scale=1.0,
        )
    )


def _staged(tmp_path: Path):
    dataset = _dataset()
    root = tmp_path / dataset.batch_id
    write_staged_fixture(dataset, root)
    return dataset, root


def _manifest(root: Path) -> dict[str, object]:
    return json.loads((root / "manifest.json").read_text(encoding="utf-8"))


def _write_manifest(root: Path, manifest: dict[str, object]) -> None:
    (root / "manifest.json").write_text(canonical_json(manifest) + "\n", encoding="utf-8")


def _write_source(root: Path, source_name: str, lines: list[str]) -> None:
    path = root / "sources" / f"{source_name}.jsonl"
    content = ("\n".join(lines) + "\n").encode("utf-8")
    path.write_bytes(content)
    manifest = _manifest(root)
    entry = next(item for item in manifest["files"] if item["source_name"] == source_name)
    entry["size_bytes"] = len(content)
    entry["sha256"] = sha256(content).hexdigest()
    _write_manifest(root, manifest)


def test_writer_round_trips_the_generated_dataset_deterministically(tmp_path: Path) -> None:
    dataset = _dataset()
    root = tmp_path / dataset.batch_id
    write_staged_fixture(dataset, root)
    manifest = _manifest(root)

    assert manifest["batch_id"] == dataset.batch_id
    assert manifest["logical_sha256"] == dataset.logical_sha256
    assert manifest["record_count"] == len(dataset.records)
    expected_counts = dict(
        sorted(Counter(record.source_name for record in dataset.records).items())
    )
    assert manifest["source_counts"] == expected_counts
    assert all(item["size_bytes"] <= MAX_STAGED_FILE_BYTES for item in manifest["files"])

    first = read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)
    second = read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)
    assert first == dataset
    assert second == first

    repeated_root = tmp_path / "repeated" / dataset.batch_id
    write_staged_fixture(dataset, repeated_root)
    assert (repeated_root / "manifest.json").read_bytes() == (root / "manifest.json").read_bytes()
    for source_path in (root / "sources").iterdir():
        assert (repeated_root / "sources" / source_path.name).read_bytes() == source_path.read_bytes()


def test_writer_refuses_a_non_empty_destination(tmp_path: Path) -> None:
    dataset = _dataset()
    destination = tmp_path / "staged"
    destination.mkdir()
    (destination / "keep.txt").write_text("existing", encoding="utf-8")

    with pytest.raises(StagedFixtureError, match="must be empty"):
        write_staged_fixture(dataset, destination)


def test_batch_id_and_volume_root_guards_reject_alternate_paths(tmp_path: Path) -> None:
    dataset = _dataset()
    with pytest.raises(StagedFixtureError, match="batch_id"):
        validate_batch_id("batch-XYZ")
    with pytest.raises(StagedFixtureError, match="batch_id"):
        staged_fixture_root("../../../default")

    approved = staged_fixture_root(dataset.batch_id)
    assert validate_staged_fixture_root(approved + "/", dataset.batch_id) == approved
    for candidate in (
        approved.replace("incident_corpus", "incident_inputs"),
        approved.rsplit("/", 1)[0],
        approved + "-other",
        approved.replace("/", "\\"),
        "",
    ):
        with pytest.raises(StagedFixtureError, match="must be exactly|non-empty|forward-slash"):
            validate_staged_fixture_root(candidate, dataset.batch_id)


def test_reader_rejects_a_manifest_for_another_batch(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    other = _dataset(seed=7).batch_id

    with pytest.raises(StagedFixtureError, match="requested batch"):
        read_staged_fixture(LocalFiles(), str(root), other)


def test_reader_rejects_extra_or_missing_root_entries(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    (root / "notes.txt").write_text("not part of the allowlist", encoding="utf-8")
    with pytest.raises(StagedFixtureError, match="exactly"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    (root / "notes.txt").unlink()
    (root / "manifest.json").unlink()
    with pytest.raises(StagedFixtureError, match="exactly"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_extra_or_missing_source_files(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    source_path = root / "sources" / "alert_event.jsonl"
    extra = root / "sources" / "evaluator_labels.jsonl"
    extra.write_bytes(source_path.read_bytes())
    with pytest.raises(StagedFixtureError, match="allowlist"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    extra.unlink()
    source_path.unlink()
    with pytest.raises(StagedFixtureError, match="allowlist|line count|hash|size"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_changed_file_size_or_hash(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    path = root / "sources" / "alert_event.jsonl"
    path.write_bytes(path.read_bytes()[:-1])
    with pytest.raises(StagedFixtureError, match="size"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "second")
    path = root / "sources" / "alert_event.jsonl"
    content = path.read_bytes()
    path.write_bytes(content.replace(b'"source_name":"alert_event"', b'"source_name":"alert_evenT"', 1))
    with pytest.raises(StagedFixtureError, match="hash"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_payload_and_availability_tampering(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    lines = (root / "sources" / "alert_event.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["payload_sha256"] = "0" * 64
    lines[0] = canonical_json(record)
    _write_source(root, "alert_event", lines)
    with pytest.raises(StagedFixtureError, match="payload_sha256"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "second")
    lines = (root / "sources" / "alert_event.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["source_available_at_utc"] = "2030-04-15T14:20:01Z"
    lines[0] = canonical_json(record)
    _write_source(root, "alert_event", lines)
    with pytest.raises(StagedFixtureError, match="availability"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


@pytest.mark.parametrize(
    "timestamp",
    [
        pytest.param("2030-04-15T14:20:00+00:00", id="offset-form"),
        pytest.param("2030-04-15T14:20:00", id="unaware"),
        pytest.param("not-a-timestamp", id="malformed"),
    ],
)
def test_reader_rejects_noncanonical_timestamps(tmp_path: Path, timestamp: str) -> None:
    dataset, root = _staged(tmp_path)
    lines = (root / "sources" / "alert_event.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["source_available_at_utc"] = timestamp
    lines[0] = canonical_json(record)
    _write_source(root, "alert_event", lines)

    with pytest.raises(StagedFixtureError, match="canonical UTC|UTC offset|ISO-8601"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_duplicate_source_keys(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    path = root / "sources" / "alert_event.jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    lines.append(lines[0])
    _write_source(root, "alert_event", lines)

    manifest = _manifest(root)
    entry = next(item for item in manifest["files"] if item["source_name"] == "alert_event")
    entry["record_count"] += 1
    manifest["record_count"] += 1
    manifest["source_counts"]["alert_event"] += 1
    _write_manifest(root, manifest)

    with pytest.raises(StagedFixtureError, match="duplicate source key"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_manifest_contract_and_config_mismatches(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    manifest = _manifest(root)
    manifest["contract_version"] = "9.9.9"
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="version"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "second")
    manifest = _manifest(root)
    manifest["generator_version"] = "0.0.1"
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="version"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "third")
    manifest = _manifest(root)
    manifest["config_sha256"] = "f" * 64
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="config_sha256"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "fourth")
    manifest = _manifest(root)
    manifest["batch_id"] = _dataset(seed=11).batch_id
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="requested batch"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)


def test_reader_rejects_count_and_schema_drift(tmp_path: Path) -> None:
    dataset, root = _staged(tmp_path)
    manifest = _manifest(root)
    manifest["record_count"] += 1
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="record_count"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "second")
    lines = (root / "sources" / "alert_event.jsonl").read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["unexpected"] = True
    lines[0] = canonical_json(record)
    _write_source(root, "alert_event", lines)
    with pytest.raises(StagedFixtureError, match="schema"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)

    _, root = _staged(tmp_path / "third")
    manifest = _manifest(root)
    entry = manifest["files"][0]
    entry["source_name"] = "another_source"
    _write_manifest(root, manifest)
    with pytest.raises(StagedFixtureError, match="files and source_counts"):
        read_staged_fixture(LocalFiles(), str(root), dataset.batch_id)
