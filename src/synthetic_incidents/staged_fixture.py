"""Deterministic staged-fixture contract consumed by the Bronze notebook.

The local generator produces an in-memory dataset. To run Bronze from a
Databricks notebook, that dataset is written to a batch-scoped directory with
byte hashes, uploaded to the approved Bronze Volume, and read back by the
notebook. This module owns the file/manifest contract and every check that can
run before a workspace write.

Layout inside ``/Volumes/ai_incident_commander/bronze_layer/incident_corpus``::

    fixtures/<batch_id>/manifest.json
    fixtures/<batch_id>/sources/<source_name>.jsonl

This is the project's approved managed Volume; ``fixtures/`` is a reserved
staging prefix, never a corpus allowlist. The staging uploader writes only the
files named by the manifest, and corpus readers must continue to use manifest
URIs rather than scanning this Volume.

The manifest is an allowlist: extra files, missing source files, changed
payloads, a different batch, or mixed contract versions are rejected. Reading
reconstructs the same immutable ``SyntheticDataset`` the generator produced, so
the notebook can reuse the Bronze table/ownership guards unchanged.

``dbutils.fs.head`` is the only full-file read available to the serverless
notebook path, so each staged file must stay below ``MAX_STAGED_FILE_BYTES``.
A source whose serialized lines exceed that bound is written as ordered
``<source>-NNNN.jsonl`` shards instead of one file; the reader accepts
either the single legacy file or a contiguous shard set per source.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Protocol, cast

from .bronze import PROJECT_CATALOG, BRONZE_SCHEMA, validate_dataset
from .config import CONTRACT_VERSION, GENERATOR_VERSION, GeneratorConfig
from .corpus_contracts import CORPUS_VOLUME_NAME
from .generator import batch_id_for_config, logical_sha256_for
from .models import SourceRecord, SyntheticDataset
from .serialization import canonical_json, format_utc

# The project already owns this managed Volume in bronze_layer (created for
# corpus publication). Staging reuses the approved target instead of
# inventing a new Volume, and keeps fixtures under a reserved prefix so corpus
# readers never glob raw input as retrieval documents.
STAGED_FIXTURE_VOLUME = CORPUS_VOLUME_NAME
STAGED_FIXTURE_PREFIX = "fixtures"
STAGED_FIXTURE_ROOT = (
    f"/Volumes/{PROJECT_CATALOG}/{BRONZE_SCHEMA}/{STAGED_FIXTURE_VOLUME}/{STAGED_FIXTURE_PREFIX}"
)
MANIFEST_FILE_NAME = "manifest.json"
SOURCES_DIRECTORY = "sources"
MAX_STAGED_FILE_BYTES = 1024 * 1024

_BATCH_ID_PATTERN = re.compile(r"^batch-[0-9a-f]{24}$")
_SOURCE_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_MANIFEST_KEYS = frozenset(
    {
        "batch_id",
        "config_sha256",
        "contract_version",
        "document_count",
        "files",
        "generator_version",
        "logical_sha256",
        "record_count",
        "scenario",
        "scenario_clock_utc",
        "seed",
        "source_counts",
        "traffic_scale",
    }
)
_FILE_KEYS = frozenset({"name", "record_count", "sha256", "size_bytes", "source_name"})
_RECORD_KEYS = frozenset(
    {
        "payload_json",
        "payload_sha256",
        "source_available_at_utc",
        "source_name",
        "source_record_id",
        "source_version",
    }
)


class StagedFixtureError(RuntimeError):
    """A staged fixture is missing, malformed, or inconsistent with its manifest."""


@dataclass(frozen=True)
class StagedFile:
    """One direct child of a staged directory, as reported by the runtime."""

    name: str
    path: str
    size_bytes: int
    is_directory: bool


class StagedFiles(Protocol):
    """Minimal filesystem view needed to validate a staged fixture."""

    def list(self, directory: str) -> Sequence[StagedFile]: ...

    def read_bytes(self, path: str, size_bytes: int) -> bytes: ...


@dataclass(frozen=True)
class StagedFixtureFile:
    """Manifest entry for one source file; hash/size cover the exact bytes."""

    name: str
    source_name: str
    record_count: int
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class StagedFixtureManifest:
    """Validated manifest values needed to reconstruct the configured dataset."""

    batch_id: str
    config: GeneratorConfig
    contract_version: str
    generator_version: str
    logical_sha256: str
    record_count: int
    document_count: int
    source_counts: Mapping[str, int]
    files: tuple[StagedFixtureFile, ...]


def validate_batch_id(batch_id: str) -> str:
    """Return a canonical batch ID or reject a value that could reach a SQL literal."""
    if not isinstance(batch_id, str) or not _BATCH_ID_PATTERN.fullmatch(batch_id):
        raise StagedFixtureError("batch_id must look like batch-<24 lowercase hex characters>")
    return batch_id


def staged_fixture_root(batch_id: str) -> str:
    """Return the only approved Volume directory for one batch fixture."""
    return f"{STAGED_FIXTURE_ROOT}/{validate_batch_id(batch_id)}"


def validate_staged_fixture_root(root: str, batch_id: str) -> str:
    """Normalize a notebook parameter and reject anything outside the approved path.

    The notebook must not read a local mount, a default catalog, the corpus
    document prefix, or a parent directory containing several batches. Requiring
    the exact batch directory also prevents one fixture from being ingested as
    another batch ID.
    """
    if not isinstance(root, str) or not root.strip():
        raise StagedFixtureError("staged fixture root must be a non-empty Volume path")
    normalized = root.strip().rstrip("/")
    if "\\" in normalized:
        raise StagedFixtureError("staged fixture root must use forward-slash Volume paths")
    expected = staged_fixture_root(batch_id)
    if normalized != expected:
        raise StagedFixtureError(
            f"staged fixture root must be exactly {expected}; no fallback path is allowed"
        )
    return normalized


def read_staged_fixture(
    files: StagedFiles,
    root: str,
    expected_batch_id: str,
) -> SyntheticDataset:
    """Read and fully verify one staged fixture before any Bronze workspace write."""
    validate_batch_id(expected_batch_id)
    manifest = _read_manifest(files, root, expected_batch_id)
    records = _read_source_records(files, root, manifest)
    ordered_records = tuple(
        sorted(records, key=lambda row: (row.source_name, row.source_record_id, row.source_version))
    )

    counts = Counter(record.source_name for record in ordered_records)
    if dict(sorted(counts.items())) != dict(sorted(manifest.source_counts.items())):
        raise StagedFixtureError("staged records do not match the manifest source counts")
    if len(ordered_records) != manifest.record_count:
        raise StagedFixtureError("staged records do not match the manifest record count")
    documents = sum(1 for record in ordered_records if record.source_name == "document_version")
    if documents != manifest.document_count:
        raise StagedFixtureError("staged documents do not match the manifest document count")

    expected_logical = logical_sha256_for(
        manifest.config, manifest.batch_id, ordered_records
    )
    if expected_logical != manifest.logical_sha256:
        raise StagedFixtureError("staged records do not reproduce the manifest logical hash")

    dataset = SyntheticDataset(
        config=manifest.config,
        batch_id=manifest.batch_id,
        records=ordered_records,
        logical_sha256=manifest.logical_sha256,
    )
    # Reuse the Bronze input contract so the notebook and CLI reject the same
    # duplicate keys, invalid versions, and payload-hash mismatches.
    validate_dataset(dataset)
    return dataset


def write_staged_fixture(dataset: SyntheticDataset, directory: Path) -> Path:
    """Write one deterministic staged fixture for upload; return the manifest path.

    The directory must be absent or empty. Refusing to merge into an existing
    fixture keeps a mixed batch from being uploaded under one manifest; the
    staging uploader owns the separate write/reuse decision at the destination.
    """
    validate_dataset(dataset)
    config = dataset.config
    if dataset.batch_id != batch_id_for_config(config):
        raise StagedFixtureError("dataset batch ID does not match its configuration")
    expected_logical = logical_sha256_for(config, dataset.batch_id, dataset.records)
    if dataset.logical_sha256 != expected_logical:
        raise StagedFixtureError("dataset logical hash does not match its records")

    directory = Path(directory)
    if directory.exists() and not directory.is_dir():
        raise StagedFixtureError("staged fixture destination must be a directory")
    if directory.exists() and any(directory.iterdir()):
        raise StagedFixtureError("staged fixture directory must be empty before writing")
    sources_directory = directory / SOURCES_DIRECTORY
    sources_directory.mkdir(parents=True, exist_ok=True)

    by_source: dict[str, list[SourceRecord]] = {}
    for record in dataset.records:
        by_source.setdefault(record.source_name, []).append(record)

    file_entries: list[dict[str, object]] = []
    for source_name in sorted(by_source):
        lines = [
            canonical_json(
                {
                    "payload_json": record.payload_json,
                    "payload_sha256": record.payload_sha256,
                    "source_available_at_utc": format_utc(record.source_available_at_utc),
                    "source_name": record.source_name,
                    "source_record_id": record.source_record_id,
                    "source_version": record.source_version,
                }
            )
            for record in sorted(
                by_source[source_name],
                key=lambda row: (row.source_record_id, row.source_version),
            )
        ]
        # One file per source by default; a source larger than the staged
        # file limit is sharded into ``-NNNN`` files in record order. The
        # reader validates either shape and both keep every file bounded.
        shards: list[list[str]] = [[]]
        shard_bytes = 0
        for line in lines:
            line_bytes = len(line.encode("utf-8")) + 1
            if shards[-1] and shard_bytes + line_bytes > MAX_STAGED_FILE_BYTES:
                shards.append([])
                shard_bytes = 0
            shards[-1].append(line)
            shard_bytes += line_bytes
        for shard_index, shard_lines in enumerate(shards, start=1):
            content = ("\n".join(shard_lines) + "\n").encode("utf-8")
            if len(content) > MAX_STAGED_FILE_BYTES:
                raise StagedFixtureError(
                    f"{source_name} exceeds the staged file limit; reduce the fixture or extend the reader"
                )
            if len(shards) == 1:
                file_name = f"{SOURCES_DIRECTORY}/{source_name}.jsonl"
            else:
                file_name = f"{SOURCES_DIRECTORY}/{source_name}-{shard_index:04d}.jsonl"
            (directory / file_name).write_bytes(content)
            file_entries.append(
                {
                    "name": file_name,
                    "record_count": len(shard_lines),
                    "sha256": sha256(content).hexdigest(),
                    "size_bytes": len(content),
                    "source_name": source_name,
                }
            )

    manifest = {
        "batch_id": dataset.batch_id,
        "config_sha256": config.config_sha256,
        "contract_version": CONTRACT_VERSION,
        "document_count": sum(
            1 for record in dataset.records if record.source_name == "document_version"
        ),
        "files": file_entries,
        "generator_version": GENERATOR_VERSION,
        "logical_sha256": dataset.logical_sha256,
        "record_count": len(dataset.records),
        "scenario": config.scenario,
        "scenario_clock_utc": format_utc(config.scenario_clock_utc),
        "seed": config.seed,
        "source_counts": dict(
            sorted(Counter(record.source_name for record in dataset.records).items())
        ),
        "traffic_scale": config.traffic_scale,
    }
    manifest_path = directory / MANIFEST_FILE_NAME
    manifest_path.write_text(canonical_json(manifest) + "\n", encoding="utf-8", newline="\n")
    return manifest_path


def _read_manifest(
    files: StagedFiles,
    root: str,
    expected_batch_id: str,
) -> StagedFixtureManifest:
    entries = _direct_children(files, root, "staged fixture root")
    names = {entry.name for entry in entries}
    if names != {MANIFEST_FILE_NAME, SOURCES_DIRECTORY}:
        raise StagedFixtureError(
            f"staged fixture root must contain exactly {MANIFEST_FILE_NAME} and {SOURCES_DIRECTORY}"
        )
    sources_entry = next(entry for entry in entries if entry.name == SOURCES_DIRECTORY)
    if not sources_entry.is_directory:
        raise StagedFixtureError("staged fixture requires sources to be a directory")

    manifest_entry = _file_entry(entries, MANIFEST_FILE_NAME)
    if manifest_entry.size_bytes > MAX_STAGED_FILE_BYTES:
        raise StagedFixtureError("staged manifest exceeds the supported file size")
    payload = files.read_bytes(manifest_entry.path, manifest_entry.size_bytes)
    if len(payload) != manifest_entry.size_bytes:
        raise StagedFixtureError("staged manifest was truncated while reading")
    try:
        document = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise StagedFixtureError("staged manifest is not valid UTF-8 JSON") from error
    mapping = _mapping(document, "manifest")
    if set(mapping) != _MANIFEST_KEYS:
        raise StagedFixtureError("staged manifest does not match the supported schema")

    batch_id = _string(mapping, "batch_id", "manifest")
    if not _BATCH_ID_PATTERN.fullmatch(batch_id):
        raise StagedFixtureError("manifest batch_id has an unsupported format")
    if batch_id != expected_batch_id:
        raise StagedFixtureError("manifest batch_id does not match the requested batch")

    contract_version = _string(mapping, "contract_version", "manifest")
    generator_version = _string(mapping, "generator_version", "manifest")
    if contract_version != CONTRACT_VERSION or generator_version != GENERATOR_VERSION:
        raise StagedFixtureError(
            "staged fixture contract/generator version is not supported by this notebook"
        )

    clock = _utc_timestamp(mapping, "scenario_clock_utc", "manifest")
    try:
        config = GeneratorConfig(
            scenario=_string(mapping, "scenario", "manifest"),
            seed=_signed_integer(mapping, "seed", "manifest"),
            scenario_clock_utc=clock,
            traffic_scale=_number(mapping, "traffic_scale", "manifest"),
        )
    except ValueError as error:
        raise StagedFixtureError("manifest configuration is invalid") from error

    if config.config_sha256 != _sha256(mapping, "config_sha256", "manifest"):
        raise StagedFixtureError("manifest config_sha256 does not match its configuration")
    if batch_id_for_config(config) != batch_id:
        raise StagedFixtureError("manifest batch_id does not match its configuration")

    source_counts = _source_counts(mapping, "source_counts")
    manifest_files = _staged_files(mapping, "files")
    file_sources = [entry.source_name for entry in manifest_files]
    if set(file_sources) != set(source_counts):
        raise StagedFixtureError("manifest files and source_counts describe different sources")
    files_by_source: dict[str, list[StagedFixtureFile]] = {}
    for entry in manifest_files:
        files_by_source.setdefault(entry.source_name, []).append(entry)
    for source_name, entries in files_by_source.items():
        names = sorted(entry.name for entry in entries)
        legacy_name = f"{SOURCES_DIRECTORY}/{source_name}.jsonl"
        shard_names = [
            f"{SOURCES_DIRECTORY}/{source_name}-{shard:04d}.jsonl"
            for shard in range(1, len(entries) + 1)
        ]
        if names != [legacy_name] and names != shard_names:
            raise StagedFixtureError("manifest source file name does not match its source")
        if sum(entry.record_count for entry in entries) != source_counts[source_name]:
            raise StagedFixtureError("manifest file count does not match source_counts")
    if sum(entry.record_count for entry in manifest_files) != _integer(
        mapping, "record_count", "manifest"
    ):
        raise StagedFixtureError("manifest record_count does not match its files")
    if sum(source_counts.values()) != _integer(mapping, "record_count", "manifest"):
        raise StagedFixtureError("manifest record_count does not match source_counts")

    return StagedFixtureManifest(
        batch_id=batch_id,
        config=config,
        contract_version=contract_version,
        generator_version=generator_version,
        logical_sha256=_sha256(mapping, "logical_sha256", "manifest"),
        record_count=_integer(mapping, "record_count", "manifest"),
        document_count=_integer(mapping, "document_count", "manifest"),
        source_counts=source_counts,
        files=tuple(sorted(manifest_files, key=lambda entry: entry.name)),
    )


def _read_source_records(
    files: StagedFiles,
    root: str,
    manifest: StagedFixtureManifest,
) -> list[SourceRecord]:
    sources_root = f"{root.rstrip('/')}/{SOURCES_DIRECTORY}"
    entries = _direct_children(files, sources_root, "staged sources directory")
    expected_names = {Path(entry.name).name for entry in manifest.files}
    actual_names = {entry.name for entry in entries}
    if actual_names != expected_names:
        raise StagedFixtureError("staged source files do not match the manifest allowlist")
    if any(entry.is_directory for entry in entries):
        raise StagedFixtureError("staged source files must be regular files")

    entries_by_name = {entry.name: entry for entry in entries}
    records: list[SourceRecord] = []
    seen_keys: set[tuple[str, str, int]] = set()
    for manifest_file in manifest.files:
        entry = entries_by_name[Path(manifest_file.name).name]
        if entry.size_bytes != manifest_file.size_bytes:
            raise StagedFixtureError(f"{manifest_file.name} size does not match the manifest")
        if entry.size_bytes > MAX_STAGED_FILE_BYTES:
            raise StagedFixtureError(f"{manifest_file.name} exceeds the supported file size")
        content = files.read_bytes(entry.path, entry.size_bytes)
        if len(content) != manifest_file.size_bytes:
            raise StagedFixtureError(f"{manifest_file.name} was truncated while reading")
        if sha256(content).hexdigest() != manifest_file.sha256:
            raise StagedFixtureError(f"{manifest_file.name} hash does not match the manifest")

        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError as error:
            raise StagedFixtureError(f"{manifest_file.name} is not valid UTF-8") from error
        lines = text.splitlines()
        if len(lines) != manifest_file.record_count:
            raise StagedFixtureError(f"{manifest_file.name} line count does not match the manifest")
        for line in lines:
            record = _stage_record(line, manifest_file.source_name)
            key = (record.source_name, record.source_record_id, record.source_version)
            if key in seen_keys:
                raise StagedFixtureError("staged fixture contains a duplicate source key/version")
            seen_keys.add(key)
            records.append(record)
    return records


def _stage_record(line: str, expected_source_name: str) -> SourceRecord:
    try:
        document = json.loads(line)
    except json.JSONDecodeError as error:
        raise StagedFixtureError("staged source line is not valid JSON") from error
    mapping = _mapping(document, "source record")
    if set(mapping) != _RECORD_KEYS:
        raise StagedFixtureError("staged source record does not match the supported schema")
    source_name = _string(mapping, "source_name", "source record")
    if source_name != expected_source_name:
        raise StagedFixtureError("staged source record is in the wrong source file")
    source_record_id = _string(mapping, "source_record_id", "source record")
    if not source_record_id:
        raise StagedFixtureError("staged source_record_id must not be empty")
    source_version = _integer(mapping, "source_version", "source record")
    if source_version <= 0:
        raise StagedFixtureError("staged source_version must be positive")
    available_at = _utc_timestamp(mapping, "source_available_at_utc", "source record")
    payload_json = _string(mapping, "payload_json", "source record")
    try:
        payload = json.loads(payload_json)
    except json.JSONDecodeError as error:
        raise StagedFixtureError("staged payload_json is not valid JSON") from error
    if not isinstance(payload, dict):
        raise StagedFixtureError("staged payload_json must encode an object")
    payload_sha256 = _sha256(mapping, "payload_sha256", "source record")
    if sha256(payload_json.encode("utf-8")).hexdigest() != payload_sha256:
        raise StagedFixtureError("staged payload_sha256 does not match payload_json")
    if payload.get("source_available_at_utc") != format_utc(available_at):
        raise StagedFixtureError("staged availability does not match the raw payload")
    return SourceRecord(
        source_name=source_name,
        source_record_id=source_record_id,
        source_version=source_version,
        source_available_at_utc=available_at,
        payload_json=payload_json,
        payload_sha256=payload_sha256,
    )


def _direct_children(files: StagedFiles, directory: str, label: str) -> tuple[StagedFile, ...]:
    try:
        entries = tuple(files.list(directory))
    except Exception as error:
        raise StagedFixtureError(f"cannot list {label}") from error
    if not entries:
        raise StagedFixtureError(f"{label} is empty or missing")
    if len({entry.name for entry in entries}) != len(entries):
        raise StagedFixtureError(f"{label} contains duplicate entries")
    return entries


def _file_entry(entries: Sequence[StagedFile], name: str) -> StagedFile:
    matches = [entry for entry in entries if entry.name == name]
    if len(matches) != 1 or matches[0].is_directory:
        raise StagedFixtureError(f"staged fixture requires one regular {name} file")
    return matches[0]


def _staged_files(mapping: Mapping[str, object], key: str) -> tuple[StagedFixtureFile, ...]:
    value = mapping.get(key)
    if not isinstance(value, list) or not value:
        raise StagedFixtureError("manifest files must be a non-empty list")
    files: list[StagedFixtureFile] = []
    for item in value:
        entry = _mapping(item, "manifest file")
        if set(entry) != _FILE_KEYS:
            raise StagedFixtureError("manifest file does not match the supported schema")
        source_name = _string(entry, "source_name", "manifest file")
        if not _SOURCE_NAME_PATTERN.fullmatch(source_name):
            raise StagedFixtureError("manifest file source_name has an unsupported format")
        record_count = _integer(entry, "record_count", "manifest file")
        if record_count <= 0:
            raise StagedFixtureError("manifest file record_count must be positive")
        size_bytes = _integer(entry, "size_bytes", "manifest file")
        if size_bytes <= 0 or size_bytes > MAX_STAGED_FILE_BYTES:
            raise StagedFixtureError("manifest file size_bytes is outside the supported range")
        files.append(
            StagedFixtureFile(
                name=_string(entry, "name", "manifest file"),
                source_name=source_name,
                record_count=record_count,
                size_bytes=size_bytes,
                sha256=_sha256(entry, "sha256", "manifest file"),
            )
        )
    return tuple(files)


def _source_counts(mapping: Mapping[str, object], key: str) -> Mapping[str, int]:
    value = mapping.get(key)
    if not isinstance(value, dict) or not value:
        raise StagedFixtureError("manifest source_counts must be a non-empty object")
    counts: dict[str, int] = {}
    for source_name, count in value.items():
        if not isinstance(source_name, str) or not _SOURCE_NAME_PATTERN.fullmatch(source_name):
            raise StagedFixtureError("manifest source_counts has an unsupported source name")
        if not isinstance(count, int) or isinstance(count, bool) or count <= 0:
            raise StagedFixtureError("manifest source_counts values must be positive integers")
        counts[source_name] = count
    return counts


def _mapping(value: object, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise StagedFixtureError(f"{label} is not an object")
    return cast(Mapping[str, object], value)


def _string(mapping: Mapping[str, object], key: str, label: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value:
        raise StagedFixtureError(f"{label} {key} must be a non-empty string")
    return value


def _integer(mapping: Mapping[str, object], key: str, label: str) -> int:
    value = mapping.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise StagedFixtureError(f"{label} {key} must be a non-negative integer")
    return value


def _signed_integer(mapping: Mapping[str, object], key: str, label: str) -> int:
    value = mapping.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise StagedFixtureError(f"{label} {key} must be an integer")
    return value


def _number(mapping: Mapping[str, object], key: str, label: str) -> float:
    value = mapping.get(key)
    if not isinstance(value, float) or isinstance(value, bool):
        raise StagedFixtureError(f"{label} {key} must be a number")
    return value


def _sha256(mapping: Mapping[str, object], key: str, label: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not _SHA256_PATTERN.fullmatch(value):
        raise StagedFixtureError(f"{label} {key} must be a lowercase SHA-256 hex digest")
    return value


def _utc_timestamp(mapping: Mapping[str, object], key: str, label: str) -> datetime:
    value = _string(mapping, key, label)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise StagedFixtureError(f"{label} {key} is not an ISO-8601 timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise StagedFixtureError(f"{label} {key} must include a UTC offset")
    if format_utc(parsed) != value:
        raise StagedFixtureError(f"{label} {key} must use canonical UTC 'Z' formatting")
    return parsed
