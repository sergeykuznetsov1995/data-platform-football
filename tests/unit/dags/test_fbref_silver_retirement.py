"""Repository contract for FBref Silver retirement vs Charter §8 replacement."""

import ast
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[3]
PARENTS = (
    "dags/utils/fbref_current_dag_factory.py",
    "dags/dag_backfill_fbref.py",
    "dags/dag_fbref_history_controller.py",
    "dags/dag_replay_fbref.py",
)


def test_legacy_fbref_silver_sql_are_absent_and_charter8_dag_is_isolated():
    legacy_sql = tuple(
        (ROOT / "dags" / "sql" / "silver").glob("fbref_*.sql")
    )
    charter_dag = ROOT / "dags" / "dag_transform_fbref_silver.py"

    assert legacy_sql == ()
    assert charter_dag.is_file()

    dag_source = charter_dag.read_text(encoding="utf-8")
    tree = ast.parse(dag_source)
    imported_modules = [
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    ]
    imported_modules.extend(
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    )
    assert "utils.fbref_silver_tasks" in imported_modules
    assert not any(
        mod == "utils.silver_tasks" or mod.endswith(".silver_tasks")
        for mod in imported_modules
    )
    assert "is_paused_upon_creation=True" in dag_source


def test_legacy_fbref_silver_openmetadata_descriptions_are_absent():
    legacy_descriptions = tuple(
        (ROOT / "configs" / "openmetadata" / "descriptions").glob(
            "silver_fbref_*.yaml"
        )
    )

    assert legacy_descriptions == ()


def test_ci_dagbag_counts_match_bronze_parents_and_charter8_silver():
    workflow = (ROOT / ".github" / "workflows" / "fbref-ci.yml").read_text(
        encoding="utf-8"
    )

    assert (
        '"dag_ingest_fbref": (root / "dags/dag_ingest_fbref.py", 16)'
        in workflow
    )
    assert (
        '"dag_backfill_fbref": (root / "dags/dag_backfill_fbref.py", 17)'
        in workflow
    )
    assert '"dag_replay_fbref": (root / "dags/dag_replay_fbref.py", 9)' in workflow
    assert '"dag_fbref_history_controller": (root / "dags/dag_fbref_history_controller.py", 18)' in workflow
    assert (
        '"dag_transform_fbref_silver": (\n'
        '                  root / "dags/dag_transform_fbref_silver.py",\n'
        '                  22,\n'
        '              )'
        in workflow
        or '"dag_transform_fbref_silver": (root / "dags/dag_transform_fbref_silver.py", 22)'
        in workflow
    )


@pytest.mark.parametrize("relative_path", PARENTS)
def test_fbref_bronze_parents_do_not_trigger_legacy_silver(relative_path):
    source = (ROOT / relative_path).read_text(encoding="utf-8")

    assert "dag_transform_fbref_silver" not in source
    assert "fbref_silver__" not in source
    assert "trigger_silver_transform" not in source
