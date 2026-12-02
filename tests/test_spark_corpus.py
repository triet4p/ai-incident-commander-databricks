from __future__ import annotations

from hashlib import sha256

import pytest

from synthetic_incidents.corpus import (
    CorpusConflictError,
    CorpusGuardError,
    validate_corpus_inspection,
)
from synthetic_incidents.corpus_contracts import (
    BRONZE_SCHEMA,
    CORPUS_VOLUME_COMMENT,
    CORPUS_VOLUME_NAME,
    CORPUS_VOLUME_URI,
    PROJECT_CATALOG,
    CorpusInspection,
)
from synthetic_incidents.databricks_spark_corpus import NotebookVolumeFiles


class MemoryVolumeFiles:
    def __init__(self) -> None:
        self.files: dict[str, str] = {}
        self.put_calls: list[tuple[str, bool]] = []

    def put(self, path: str, contents: str, overwrite: bool = False) -> bool:
        self.put_calls.append((path, overwrite))
        if path in self.files and not overwrite:
            raise FileExistsError(path)
        self.files[path] = contents
        return True

    def head(self, path: str, max_bytes: int = 65536) -> str:
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path][:max_bytes]


class FixedExecutor:
    def __init__(self, results: list[list[dict[str, object]]]) -> None:
        self.results = iter(results)
        self.statements: list[str] = []

    def query(self, statement: str) -> list[dict[str, object]]:
        self.statements.append(statement)
        return next(self.results)


def _uri(content: bytes) -> str:
    digest = sha256(content).hexdigest()
    return f"{CORPUS_VOLUME_URI}/doc-1-v1-s1-{digest}.md"


def test_notebook_volume_writes_exact_uri_without_overwrite_and_reads_back() -> None:
    fs = MemoryVolumeFiles()
    volume = NotebookVolumeFiles(FixedExecutor([]), fs)  # type: ignore[arg-type]
    content = "runbook: café\n".encode("utf-8")
    uri = _uri(content)

    volume.write_file(uri, content)

    assert fs.put_calls == [(uri, False)]
    assert volume.read_file(uri) == content


def test_notebook_volume_replay_accepts_same_bytes_but_rejects_conflict() -> None:
    fs = MemoryVolumeFiles()
    volume = NotebookVolumeFiles(FixedExecutor([]), fs)  # type: ignore[arg-type]
    content = b"immutable document\n"
    uri = _uri(content)
    fs.files[uri] = content.decode("utf-8")

    volume.write_file(uri, content)
    assert volume.read_file(uri) == content

    with pytest.raises(CorpusConflictError, match="different bytes"):
        volume.write_file(uri, b"different bytes")
    assert fs.files[uri] == content.decode("utf-8")


def test_notebook_volume_rejects_uri_outside_fixed_volume() -> None:
    volume = NotebookVolumeFiles(FixedExecutor([]), MemoryVolumeFiles())  # type: ignore[arg-type]

    with pytest.raises(CorpusGuardError, match="outside the fixed managed Bronze Volume"):
        volume.read_file("/Volumes/other/schema/volume/doc-v1-s1-" + "a" * 64 + ".md")


def test_notebook_volume_inspection_uses_fixed_volume_metadata() -> None:
    executor = FixedExecutor(
        [
            [{"volume_name": "incident_corpus"}],
            [
                {"info_name": "catalog_name", "info_value": "ai_incident_commander"},
                {"info_name": "schema_name", "info_value": "bronze_layer"},
                {"info_name": "volume_name", "info_value": "incident_corpus"},
                {"info_name": "volume_type", "info_value": "MANAGED"},
                {"info_name": "owner", "info_value": "notebook-owner"},
                {"info_name": "comment", "info_value": "ai-incident-commander-managed-retrieval-corpus-v1"},
            ],
        ]
    )
    volume = NotebookVolumeFiles(executor, MemoryVolumeFiles()).inspect_volume()  # type: ignore[arg-type]

    assert volume is not None
    assert (volume.catalog, volume.schema, volume.name, volume.volume_type, volume.owner) == (
        "ai_incident_commander",
        "bronze_layer",
        "incident_corpus",
        "MANAGED",
        "notebook-owner",
    )
    assert executor.statements == [
        "SHOW VOLUMES IN ai_incident_commander.bronze_layer",
        "DESCRIBE VOLUME ai_incident_commander.bronze_layer.incident_corpus",
    ]


def test_notebook_volume_inspection_accepts_serverless_flat_describe_row() -> None:
    executor = FixedExecutor(
        [
            [{"database": BRONZE_SCHEMA, "volume_name": CORPUS_VOLUME_NAME}],
            [
                {
                    "catalog": PROJECT_CATALOG,
                    "comment": CORPUS_VOLUME_COMMENT,
                    "database": BRONZE_SCHEMA,
                    "name": CORPUS_VOLUME_NAME,
                    "owner": "notebook-owner",
                    "securable_kind": "VOLUME_DB_STORAGE",
                    "securable_type": "VOLUME",
                    "storage_location": "redacted",
                    "volume_type": "MANAGED",
                }
            ],
        ]
    )

    volume = NotebookVolumeFiles(executor, MemoryVolumeFiles()).inspect_volume()  # type: ignore[arg-type]

    assert volume is not None
    assert (volume.catalog, volume.schema, volume.name, volume.volume_type, volume.owner) == (
        PROJECT_CATALOG,
        BRONZE_SCHEMA,
        CORPUS_VOLUME_NAME,
        "MANAGED",
        "notebook-owner",
    )
    validate_corpus_inspection(CorpusInspection("notebook-owner", volume, None))


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("catalog", "other_catalog", "fixed Bronze Volume"),
        ("database", "other_schema", "fixed Bronze Volume"),
        ("name", "other_volume", "fixed Bronze Volume"),
        ("volume_type", "EXTERNAL", "managed Unity Catalog Volume"),
        ("owner", "other-owner", "not owned by the active Databricks identity"),
        ("comment", "unmarked", "ownership marker"),
    ],
)
def test_notebook_volume_flat_metadata_refuses_guard_mismatches(
    field: str,
    value: str,
    message: str,
) -> None:
    description = {
        "catalog": PROJECT_CATALOG,
        "comment": CORPUS_VOLUME_COMMENT,
        "database": BRONZE_SCHEMA,
        "name": CORPUS_VOLUME_NAME,
        "owner": "notebook-owner",
        "securable_kind": "VOLUME_DB_STORAGE",
        "securable_type": "VOLUME",
        "volume_type": "MANAGED",
    }
    description[field] = value
    executor = FixedExecutor(
        [
            [{"volume_name": CORPUS_VOLUME_NAME}],
            [description],
        ]
    )
    volume = NotebookVolumeFiles(executor, MemoryVolumeFiles()).inspect_volume()  # type: ignore[arg-type]
    assert volume is not None

    with pytest.raises(CorpusGuardError, match=message):
        validate_corpus_inspection(CorpusInspection("notebook-owner", volume, None))


def test_notebook_volume_inspection_does_not_default_missing_volume_name() -> None:
    executor = FixedExecutor(
        [
            [{"volume_name": CORPUS_VOLUME_NAME}],
            [
                {
                    "catalog": PROJECT_CATALOG,
                    "database": BRONZE_SCHEMA,
                    "volume_type": "MANAGED",
                    "owner": "notebook-owner",
                    "comment": CORPUS_VOLUME_COMMENT,
                }
            ],
        ]
    )
    volume = NotebookVolumeFiles(executor, MemoryVolumeFiles()).inspect_volume()  # type: ignore[arg-type]
    assert volume is not None

    with pytest.raises(CorpusGuardError, match="fixed Bronze Volume"):
        validate_corpus_inspection(CorpusInspection("notebook-owner", volume, None))
