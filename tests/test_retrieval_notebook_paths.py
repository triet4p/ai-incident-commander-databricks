"""Source-root discovery for the filters and ranking retrieval notebooks."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

NOTEBOOKS = ("retrieval_filters.py", "retrieval_ranking.py")
PROJECT_ROOT = Path(__file__).resolve().parents[1]


class _Widgets:
    def __init__(self, value: str) -> None:
        self.value = value
        self.requested: list[str] = []

    def get(self, name: str) -> str:
        assert name == "project_src_path"
        self.requested.append(name)
        return self.value


class _Dbutils:
    def __init__(self, value: str) -> None:
        self.widgets = _Widgets(value)


def _project_source_root(notebook: str, widget_value: str) -> Path:
    path = PROJECT_ROOT / "notebooks" / notebook
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "project_source_root"
    )
    namespace: dict[str, Any] = {
        "Path": Path,
        "dbutils": _Dbutils(widget_value),
    }
    module = ast.Module(body=[function], type_ignores=[])
    exec(compile(module, str(path), "exec"), namespace)
    root: Path = namespace["project_source_root"]()
    return root


def _source_package(root: Path) -> Path:
    package = root / "synthetic_incidents"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    return root


def _repository(root: Path) -> Path:
    _source_package(root / "src")
    return root


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_declared_widget_root_wins_over_cwd(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    working_repo = _repository(tmp_path / "working-repo")
    declared_repo = _repository(tmp_path / "declared-repo")
    monkeypatch.chdir(working_repo)

    assert (
        _project_source_root(notebook, str(declared_repo / "src"))
        == declared_repo / "src"
    )


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_declared_widget_accepts_repository_root(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    declared_repo = _repository(tmp_path / "declared-repo")
    monkeypatch.chdir(tmp_path)

    assert _project_source_root(notebook, str(declared_repo)) == declared_repo / "src"


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_declared_widget_accepts_src_directory(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    declared_repo = _repository(tmp_path / "declared-repo")
    monkeypatch.chdir(tmp_path)

    assert _project_source_root(notebook, str(declared_repo / "src")) == (
        declared_repo / "src"
    )


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_cwd_fallback_from_repository_root(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repository(tmp_path / "repo")
    monkeypatch.chdir(repo)

    assert _project_source_root(notebook, "") == repo / "src"


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_cwd_fallback_from_nested_directory(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repository(tmp_path / "repo")
    nested = repo / "notebooks"
    nested.mkdir()
    monkeypatch.chdir(nested)

    assert _project_source_root(notebook, "") == repo / "src"


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_cwd_fallback_from_src_directory(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repository(tmp_path / "repo")
    monkeypatch.chdir(repo / "src")

    assert _project_source_root(notebook, "") == repo / "src"


@pytest.mark.parametrize("notebook", NOTEBOOKS)
def test_missing_package_raises_clear_error(
    notebook: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    with pytest.raises(RuntimeError, match="project_src_path"):
        _project_source_root(notebook, "")
