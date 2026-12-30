"""RE2-safety and routing tests for the shared scheduler dags/.airflowignore."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
SHARED_IGNORE = ROOT / "dags" / ".airflowignore"

ISOLATED_ONLY_DAGS = (
    "dag_sofascore_manifest_maintenance.py",
    "dag_sofascore_schedule_maintenance.py",
    "dag_players_sofascore_all_mens.py",
    "dag_heatmaps_sofascore_all_mens.py",
    "dag_replay_sofascore_raw.py",
    "dag_sofascore_pipeline.py",
    "dag_identity_daily.py",
    "dag_orchestrate_fotmob.py",
    "dag_collect_fotmob_players.py",
    "dag_ingest_sofifa_v2.py",
)

ACTIVE_AND_COMPAT_VISIBLE_DAGS = (
    "dag_fbref_history_controller.py",
    "dag_fbref_stage_janitor.py",
    "dag_iceberg_maintenance.py",
    "dag_iceberg_maintenance_daily.py",
    "dag_ingest_clubelo.py",
    "dag_ingest_fbref.py",
    "dag_ingest_matchhistory.py",
    "dag_proxy_traffic_report.py",
    "dag_transform_clubelo_silver.py",
    "dag_transform_espn_silver.py",
    "dag_transform_fbref_silver.py",
    "dag_transform_fotmob_silver_v2.py",
    "dag_transform_sofascore_silver.py",
    "dag_transform_transfermarkt_silver.py",
    # Loaded directly by tests/integration/test_{e3,e4,e5,t5}_dag_imports.py
    "dag_ingest_sofascore.py",
    "dag_ingest_fotmob.py",
    "dag_ingest_whoscored.py",
    "dag_ingest_transfermarkt.py",
)


def _patterns() -> list[str]:
    return [
        line.strip()
        for line in SHARED_IGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _tracked_dags_py() -> list[str]:
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "dags"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    return [p[len("dags/") :] for p in out if p.endswith(".py")]


def test_shared_airflowignore_patterns_are_re2_safe() -> None:
    patterns = _patterns()
    assert patterns
    for pat in patterns:
        assert "(?!" not in pat, f"RE2 ignores negative lookahead: {pat!r}"
        assert "#" not in pat, f"Airflow strips '#' as inline comment: {pat!r}"
        re.compile(pat)


def test_shared_airflowignore_hides_helper_dirs_and_init() -> None:
    compiled = [re.compile(p) for p in _patterns()]
    helpers = [
        rel
        for rel in _tracked_dags_py()
        if rel == "__init__.py"
        or rel.startswith(("scripts/", "utils/", "plugins/"))
    ]
    assert helpers, "expected tracked helper files under dags/"
    leaked = [rel for rel in helpers if not any(p.search(rel) for p in compiled)]
    assert not leaked, f"helper files leaked into shared DagBag: {leaked}"

    for synthetic in ("__pycache__/foo.pyc", "configs/x.py", "sql/query.sql"):
        assert any(p.search(synthetic) for p in compiled), synthetic


def test_shared_airflowignore_hides_isolated_only_dags() -> None:
    compiled = [re.compile(p) for p in _patterns()]
    for dag in ISOLATED_ONLY_DAGS:
        assert any(p.search(dag) for p in compiled), f"isolated DAG leaked: {dag}"


def test_shared_airflowignore_keeps_active_and_compat_dags_visible() -> None:
    compiled = [re.compile(p) for p in _patterns()]
    for dag in ACTIVE_AND_COMPAT_VISIBLE_DAGS:
        assert not any(p.search(dag) for p in compiled), f"required DAG hidden: {dag}"
