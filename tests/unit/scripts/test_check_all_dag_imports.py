"""Unit tests for scripts/ci/check_all_dag_imports.py."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
SCRIPT_PATH = REPO_ROOT / "scripts/ci/check_all_dag_imports.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("check_all_dag_imports", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load_module()


def test_discover_all_dag_files_includes_main_and_espn_dags():
    files = mod.discover_all_dag_files(REPO_ROOT)
    rels = {p.relative_to(REPO_ROOT).as_posix() for p in files}
    assert len(rels) >= 55
    assert "dags/dag_ingest_fbref.py" in rels
    assert "dags/dag_ingest_transfermarkt.py" in rels
    assert "dags/dag_orchestrate_fotmob.py" in rels
    assert "deploy/espn/dags/dag_espn_current.py" in rels
    assert "deploy/espn/dags/dag_espn_history.py" in rels


def test_verify_all_dags_succeeds_on_clean_bag_and_enables_shared_with_grouped_airflowignore(tmp_path):
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags/dag_a.py").write_text("# dag_a\n", encoding="utf-8")
    (tmp_path / "dags/.airflowignore").write_text(
        "# comment mentioning utils/ must be stripped\n"
        "^(?:configs|plugins|scripts|sql|utils|__pycache__)(?:$|/)\n",
        encoding="utf-8",
    )
    (tmp_path / "deploy/espn/dags").mkdir(parents=True)
    (tmp_path / "deploy/espn/dags/dag_espn_current.py").write_text("# espn\n", encoding="utf-8")
    for rel in (
        "deploy/sofascore/.airflowignore",
        "deploy/fotmob/isolated.airflowignore",
        "deploy/transfermarkt/.airflowignore",
        "deploy/whoscored/.airflowignore",
    ):
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("^utils/\n", encoding="utf-8")

    visited: list[str] = []

    def fake_dagbag(*, dag_folder: str, include_examples: bool, safe_mode: bool):
        assert include_examples is False
        visited.append(f"{Path(dag_folder).name}:safe={safe_mode}")
        fake_dag = SimpleNamespace(tasks=["t1", "t2"])
        return SimpleNamespace(import_errors={}, dags={Path(dag_folder).stem: fake_dag})

    counts = mod.verify_all_dags(tmp_path, dagbag_factory=fake_dagbag)
    assert counts == {"dag_a": 2, "dag_espn_current": 2}
    assert "shared:safe=True" in visited
    assert "espn:safe=True" in visited


def test_comment_only_utils_mention_does_not_enable_shared_contour(tmp_path):
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags/.airflowignore").write_text("# TODO: add ^utils/ after #2639\n", encoding="utf-8")
    names = [name for name, _, _ in mod.contour_specs(tmp_path)]
    assert "shared" not in names


def test_verify_all_dags_fails_closed_on_duplicate_dag_id_and_missing_contour_ignore(tmp_path):
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags/dag_one.py").write_text("# 1\n", encoding="utf-8")
    (tmp_path / "dags/dag_two.py").write_text("# 2\n", encoding="utf-8")

    def dup_dagbag(*, dag_folder: str, include_examples: bool, safe_mode: bool):
        del dag_folder, include_examples, safe_mode
        return SimpleNamespace(import_errors={}, dags={"same_dag_id": SimpleNamespace(tasks=["t1"])})

    with pytest.raises(SystemExit, match="duplicate dag_id"):
        mod.verify_all_dags(tmp_path, dagbag_factory=dup_dagbag)

    # Unique dag_id per file, but missing required contour .airflowignore
    def ok_file_dagbag(*, dag_folder: str, include_examples: bool, safe_mode: bool):
        del include_examples, safe_mode
        return SimpleNamespace(import_errors={}, dags={Path(dag_folder).stem: SimpleNamespace(tasks=["t1"])})

    with pytest.raises(SystemExit, match="missing required .airflowignore"):
        mod.verify_all_dags(tmp_path, dagbag_factory=ok_file_dagbag)


def test_verify_all_dags_fails_closed_on_import_error(tmp_path):
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags/dag_broken.py").write_text("# broken\n", encoding="utf-8")

    def broken_dagbag(*, dag_folder: str, include_examples: bool, safe_mode: bool):
        return SimpleNamespace(import_errors={dag_folder: "SyntaxError: bad"}, dags={})

    with pytest.raises(SystemExit, match="real Airflow per-file DAG import errors"):
        mod.verify_all_dags(tmp_path, dagbag_factory=broken_dagbag)
