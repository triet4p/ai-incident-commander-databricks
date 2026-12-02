from __future__ import annotations

import pytest

from synthetic_incidents.databricks_bronze import VolumeStagedFiles
from synthetic_incidents.staged_fixture import MAX_STAGED_FILE_BYTES, StagedFixtureError


class _Entry:
    def __init__(self, name: str, path: str, size: int, is_directory: bool) -> None:
        self.name = name
        self.path = path
        self.size = size
        self.isDir = is_directory


class _Fs:
    def __init__(self) -> None:
        self.head_calls: list[tuple[str, int]] = []

    def ls(self, directory: str) -> list[_Entry]:
        return [
            _Entry("manifest.json", f"{directory}/manifest.json", 12, False),
            _Entry("sources", f"{directory}/sources", 0, True),
        ]

    def head(self, path: str, max_bytes: int) -> str:
        self.head_calls.append((path, max_bytes))
        return '{"batch":1}'[:max_bytes]


class _Dbutils:
    def __init__(self) -> None:
        self.fs = _Fs()


def test_volume_adapter_maps_dbutils_entries_and_reads_exact_utf8() -> None:
    dbutils = _Dbutils()
    files = VolumeStagedFiles(dbutils)

    entries = files.list("/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/x")
    assert [(entry.name, entry.size_bytes, entry.is_directory) for entry in entries] == [
        ("manifest.json", 12, False),
        ("sources", 0, True),
    ]

    assert files.read_bytes(entries[0].path, entries[0].size_bytes) == b'{"batch":1}'
    assert dbutils.fs.head_calls == [(entries[0].path, 12)]


def test_volume_adapter_rejects_a_file_beyond_the_read_limit() -> None:
    files = VolumeStagedFiles(_Dbutils())

    with pytest.raises(StagedFixtureError, match="exceeds"):
        files.read_bytes("/Volumes/x", MAX_STAGED_FILE_BYTES + 1)
