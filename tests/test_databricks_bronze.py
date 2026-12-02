from __future__ import annotations

import json
from pathlib import Path

import pytest

from synthetic_incidents.config import GeneratorConfig
from synthetic_incidents.databricks_bronze import VolumeStagedFiles
from synthetic_incidents.generator import generate_dataset
from synthetic_incidents.models import SyntheticDataset
from synthetic_incidents.staged_fixture import (
    MAX_STAGED_FILE_BYTES,
    StagedFixtureError,
    read_staged_fixture,
    staged_fixture_root,
    write_staged_fixture,
)


class _Entry:
    def __init__(self, name: str, path: str, size: int, is_directory: bool) -> None:
        self.name = name
        self.path = path
        self.size = size
        self._is_directory = is_directory
        self.is_dir_calls = 0

    def isDir(self) -> bool:
        self.is_dir_calls += 1
        return self._is_directory


class _BooleanEntry(_Entry):
    def __init__(self, name: str, path: str, size: int, is_directory: bool) -> None:
        super().__init__(name, path, size, is_directory)
        self.isDir = is_directory


class _Fs:
    def __init__(self, entries: list[_Entry] | None = None) -> None:
        self._entries = entries
        self.list_calls: list[str] = []
        self.head_calls: list[tuple[str, int]] = []

    def ls(self, directory: str) -> list[_Entry]:
        self.list_calls.append(directory)
        if self._entries is None:
            self._entries = [
                _Entry("manifest.json", f"{directory}/manifest.json", 12, False),
                _Entry("sources/", f"{directory}/sources/", 0, True),
            ]
        return self._entries

    def head(self, path: str, max_bytes: int) -> str:
        self.head_calls.append((path, max_bytes))
        return '{"batch":1}'[:max_bytes]


class _Dbutils:
    def __init__(self, fs: object | None = None) -> None:
        self.fs = fs if fs is not None else _Fs()


class _FixtureFs:
    def __init__(self, local_root: Path, volume_root: str) -> None:
        self.local_root = local_root
        self.volume_root = volume_root.rstrip("/")
        self.extra_entries: dict[str, list[_Entry]] = {}
        self.path_overrides: dict[tuple[str, str], str] = {}
        self.is_directory_overrides: dict[tuple[str, str], bool] = {}
        self.listed_entries: list[_Entry] = []
        self.list_calls: list[str] = []
        self.head_calls: list[tuple[str, int]] = []

    def ls(self, directory: str) -> list[_Entry]:
        self.list_calls.append(directory)
        local_directory = self._local_path(directory)
        entries = []
        for child in sorted(local_directory.iterdir(), key=lambda path: path.name):
            is_directory = self.is_directory_overrides.get(
                (directory, child.name), child.is_dir()
            )
            suffix = "/" if is_directory else ""
            path = self.path_overrides.get(
                (directory, child.name),
                f"dbfs:{directory.rstrip('/')}/{child.name}{suffix}",
            )
            entry = _Entry(
                f"{child.name}{suffix}",
                path,
                0 if is_directory else child.stat().st_size,
                is_directory,
            )
            entries.append(entry)
        entries.extend(self.extra_entries.get(directory, ()))
        self.listed_entries.extend(entries)
        return entries

    def head(self, path: str, max_bytes: int) -> str:
        self.head_calls.append((path, max_bytes))
        return self._local_path(path).read_bytes()[:max_bytes].decode("utf-8")

    def _local_path(self, path: str) -> Path:
        normalized = path.removeprefix("dbfs:")
        prefix = f"{self.volume_root}/"
        if normalized == self.volume_root:
            relative = ""
        elif normalized.startswith(prefix):
            relative = normalized.removeprefix(prefix)
        else:
            raise ValueError("path is outside the test Volume")
        return self.local_root.joinpath(*relative.split("/")) if relative else self.local_root


def _dataset() -> SyntheticDataset:
    return generate_dataset(
        GeneratorConfig(
            scenario="walkthrough-b",
            seed=720713,
            scenario_clock_utc="2030-04-15T14:20:00Z",
            traffic_scale=1.0,
        )
    )


def _staged_volume(tmp_path: Path) -> tuple[SyntheticDataset, Path, str, _FixtureFs]:
    dataset = _dataset()
    local_root = tmp_path / dataset.batch_id
    write_staged_fixture(dataset, local_root)
    volume_root = staged_fixture_root(dataset.batch_id)
    return dataset, local_root, volume_root, _FixtureFs(local_root, volume_root)


def test_volume_adapter_maps_dbutils_entries_and_reads_exact_utf8() -> None:
    dbutils = _Dbutils()
    files = VolumeStagedFiles(dbutils)

    entries = files.list("/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/x")
    assert [(entry.name, entry.size_bytes, entry.is_directory) for entry in entries] == [
        ("manifest.json", 12, False),
        ("sources", 0, True),
    ]
    assert dbutils.fs.list_calls == [
        "/Volumes/ai_incident_commander/bronze_layer/incident_corpus/fixtures/x"
    ]
    assert [entry.is_dir_calls for entry in dbutils.fs._entries] == [1, 1]

    assert files.read_bytes(entries[0].path, entries[0].size_bytes) == b'{"batch":1}'
    assert dbutils.fs.head_calls == [(entries[0].path, 12)]


def test_volume_adapter_preserves_boolean_is_dir_properties() -> None:
    directory = "/Volumes/test/fixture"
    dbutils = _Dbutils(
        _Fs(
            [
                _BooleanEntry("manifest.json", f"{directory}/manifest.json", 12, False),
                _BooleanEntry("sources/", f"{directory}/sources/", 0, True),
            ]
        )
    )

    entries = VolumeStagedFiles(dbutils).list(directory)

    assert [(entry.name, entry.is_directory) for entry in entries] == [
        ("manifest.json", False),
        ("sources", True),
    ]


def test_volume_adapter_reads_databricks_fixture_with_exact_allowed_file_calls(
    tmp_path: Path,
) -> None:
    dataset, local_root, volume_root, fs = _staged_volume(tmp_path)

    result = read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    manifest_path = local_root / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_head_calls = [
        (f"dbfs:{volume_root}/manifest.json", manifest_path.stat().st_size)
    ]
    expected_head_calls.extend(
        (
            f"dbfs:{volume_root}/{item['name']}",
            item["size_bytes"],
        )
        for item in sorted(manifest["files"], key=lambda item: item["name"])
    )

    assert result == dataset
    assert fs.list_calls == [volume_root, f"{volume_root}/sources"]
    assert fs.head_calls == expected_head_calls
    assert all(entry.is_dir_calls == 1 for entry in fs.listed_entries)


def test_volume_fixture_rejects_an_extra_root_entry_without_reading_files(
    tmp_path: Path,
) -> None:
    dataset, _, volume_root, fs = _staged_volume(tmp_path)
    fs.extra_entries[volume_root] = [
        _Entry("unexpected.txt", f"dbfs:{volume_root}/unexpected.txt", 1, False)
    ]

    with pytest.raises(StagedFixtureError, match="exactly"):
        read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    assert fs.list_calls == [volume_root]
    assert fs.head_calls == []


def test_volume_fixture_rejects_a_nested_source_path_before_reading_source_files(
    tmp_path: Path,
) -> None:
    dataset, local_root, volume_root, fs = _staged_volume(tmp_path)
    sources_root = f"{volume_root}/sources"
    fs.extra_entries[sources_root] = [
        _Entry(
            "nested/extra.jsonl",
            f"dbfs:{sources_root}/nested/extra.jsonl",
            1,
            False,
        )
    ]

    with pytest.raises(StagedFixtureError, match="cannot list staged sources directory"):
        read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    manifest = local_root / "manifest.json"
    assert fs.list_calls == [volume_root, sources_root]
    assert fs.head_calls == [(f"dbfs:{volume_root}/manifest.json", manifest.stat().st_size)]


@pytest.mark.parametrize(
    ("directory_name", "is_directory", "error"),
    [
        ("manifest.json", True, "regular manifest"),
        ("sources", False, "sources to be a directory"),
    ],
)
def test_volume_fixture_rejects_wrong_root_entry_types_before_reading(
    tmp_path: Path,
    directory_name: str,
    is_directory: bool,
    error: str,
) -> None:
    dataset, _, volume_root, fs = _staged_volume(tmp_path)
    fs.is_directory_overrides[(volume_root, directory_name)] = is_directory

    with pytest.raises(StagedFixtureError, match=error):
        read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    assert fs.head_calls == []


def test_volume_fixture_rejects_a_source_directory_instead_of_a_regular_file(
    tmp_path: Path,
) -> None:
    dataset, local_root, volume_root, fs = _staged_volume(tmp_path)
    sources_root = f"{volume_root}/sources"
    fs.is_directory_overrides[(sources_root, "alert_event.jsonl")] = True

    with pytest.raises(StagedFixtureError, match="regular files"):
        read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    manifest = local_root / "manifest.json"
    assert fs.head_calls == [(f"dbfs:{volume_root}/manifest.json", manifest.stat().st_size)]


def test_volume_fixture_rejects_a_file_path_outside_the_listed_directory(
    tmp_path: Path,
) -> None:
    dataset, _, volume_root, fs = _staged_volume(tmp_path)
    fs.path_overrides[(volume_root, "manifest.json")] = (
        "dbfs:/Volumes/unexpected/manifest.json"
    )

    with pytest.raises(StagedFixtureError, match="cannot list staged fixture root"):
        read_staged_fixture(VolumeStagedFiles(_Dbutils(fs)), volume_root, dataset.batch_id)

    assert fs.list_calls == [volume_root]
    assert fs.head_calls == []


def test_volume_adapter_rejects_a_file_beyond_the_read_limit() -> None:
    dbutils = _Dbutils()
    files = VolumeStagedFiles(dbutils)

    with pytest.raises(StagedFixtureError, match="exceeds"):
        files.read_bytes("/Volumes/x", MAX_STAGED_FILE_BYTES + 1)

    assert dbutils.fs.head_calls == []
