"""Unit tests for deploy/sofascore/safe_auto_deliver_guard.py."""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / "deploy" / "sofascore" / "safe_auto_deliver_guard.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("safe_auto_deliver_guard", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["safe_auto_deliver_guard"] = mod
    spec.loader.exec_module(mod)
    return mod


mod = _load_module()


def test_no_sofascore_changes_returns_no_source_changes():
    res = mod.classify_diff(
        ["scrapers/espn/parsers.py", "docs/operations/README.md"],
        "",
    )
    assert res.verdict == "NO_SOURCE_CHANGES"
    assert res.source_paths == []
    assert res.owner_reasons == []


def test_contract_preserving_sofascore_bugfix_is_auto_safe():
    diff_text = (
        "diff --git a/scrapers/sofascore/live_capture.py b/scrapers/sofascore/live_capture.py\n"
        "--- a/scrapers/sofascore/live_capture.py\n"
        "+++ b/scrapers/sofascore/live_capture.py\n"
        "@@ -10,1 +10,2 @@\n"
        "+    session.close()\n"
    )
    res = mod.classify_diff(
        [
            "scrapers/sofascore/live_capture.py",
            "tests/unit/scrapers/test_sofascore_live_capture.py",
        ],
        diff_text,
    )
    assert res.verdict == "AUTO_SAFE"
    assert res.owner_reasons == []
    assert "scrapers/sofascore/live_capture.py" in res.source_paths


@pytest.mark.parametrize(
    ("changed_path", "diff_text", "expected_prefix"),
    [
        (
            "configs/sofascore/workload_policy.json",
            "",
            "budget_or_rate_policy_change:",
        ),
        (
            "deploy/sofascore/airflow.compose.yaml",
            "",
            "deploy_recipe_or_env_change:",
        ),
        (
            "deploy/sofascore/auto_deliver.sh",
            "",
            "deploy_recipe_or_env_change:",
        ),
        (
            "scrapers/base/raw_store.py",
            "",
            "shared_core_change:",
        ),
        (
            "scrapers/sofascore/live_capture.py",
            (
                "diff --git a/scrapers/sofascore/live_capture.py b/scrapers/sofascore/live_capture.py\n"
                "@@ -1 +1 @@\n"
                '-PARSER_VERSION = "v1"\n'
                '+PARSER_VERSION = "v2"\n'
            ),
            "version_or_schema_bump:",
        ),
        (
            "dags/dag_refresh_sofascore_all_mens.py",
            (
                "diff --git a/dags/dag_refresh_sofascore_all_mens.py b/dags/dag_refresh_sofascore_all_mens.py\n"
                "@@ -1 +1 @@\n"
                '-    schedule="30 0,8,15 * * *",\n'
                '+    schedule="0 * * * *",\n'
            ),
            "dag_schedule_or_pool_change:",
        ),
        (
            "dags/scripts/run_sofascore_scraper.py",
            (
                "diff --git a/dags/scripts/run_sofascore_scraper.py b/dags/scripts/run_sofascore_scraper.py\n"
                "@@ -1 +1 @@\n"
                '+    cur.execute("DELETE FROM iceberg.bronze.sofascore_matches")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/sofascore/manifest.py",
            (
                "diff --git a/scrapers/sofascore/manifest.py b/scrapers/sofascore/manifest.py\n"
                "@@ -1 +1 @@\n"
                '+COLUMNS = ("id", "new_col")\n'
            ),
            "manifest_schema_change:",
        ),
    ],
)
def test_owner_gated_triggers_return_needs_owner(changed_path, diff_text, expected_prefix):
    res = mod.classify_diff([changed_path], diff_text)
    assert res.verdict == "NEEDS_OWNER"
    assert any(r.startswith(expected_prefix) for r in res.owner_reasons)


GIT = shutil.which("git")


@pytest.mark.skipif(GIT is None, reason="git not available")
def test_cli_json_and_exit_codes_against_real_git_repo(tmp_path, capsys):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "master", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@e.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)

    (repo / "scrapers" / "sofascore").mkdir(parents=True)
    (repo / "configs" / "sofascore").mkdir(parents=True)
    (repo / "scrapers" / "sofascore" / "live.py").write_text("x = 1\n", encoding="utf-8")
    (repo / "configs" / "sofascore" / "workload_policy.json").write_text("{}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "base"], check=True)
    base_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    # Safe commit
    (repo / "scrapers" / "sofascore" / "live.py").write_text("x = 2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "safe"], check=True)
    safe_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    rc_safe = mod.main(["--repo", str(repo), "--prod-sha", base_sha, "--target-sha", safe_sha, "--json"])
    assert rc_safe == 0
    out_safe = json.loads(capsys.readouterr().out)
    assert out_safe["verdict"] == "AUTO_SAFE"

    # Owner-gated commit
    (repo / "configs" / "sofascore" / "workload_policy.json").write_text('{"daily_mb": 999}\n', encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "budget"], check=True)

    rc_owner = mod.main(["--repo", str(repo), "--prod-sha", base_sha, "--target-sha", "HEAD", "--json"])
    assert rc_owner == 10
    out_owner = json.loads(capsys.readouterr().out)
    assert out_owner["verdict"] == "NEEDS_OWNER"
    assert any(r.startswith("budget_or_rate_policy_change:") for r in out_owner["owner_reasons"])

    # Bad ref -> exit 2
    rc_bad = mod.main(["--repo", str(repo), "--prod-sha", "deadbeefdeadbeef", "--target-sha", "HEAD"])
    assert rc_bad == 2


def test_sofascore_scripts_registry_and_shared_dags_utils_are_classified():
    res_script = mod.classify_diff(
        ["scripts/enrich_sofascore_all_mens_snapshot.py"],
        "",
    )
    assert res_script.verdict == "AUTO_SAFE"
    assert "scripts/enrich_sofascore_all_mens_snapshot.py" in res_script.source_paths

    res_reg = mod.classify_diff(
        ["scripts/proxy_filter/sofascore_registry.py"],
        "",
    )
    assert res_reg.verdict == "AUTO_SAFE"

    res_pool = mod.classify_diff(
        ["dags/dag_players_sofascore_all_mens.py"],
        (
            "diff --git a/dags/dag_players_sofascore_all_mens.py b/dags/dag_players_sofascore_all_mens.py\n"
            "@@ -1 +1 @@\n"
            '+    pool="sofascore_players_pool",\n'
        ),
    )
    assert res_pool.verdict == "NEEDS_OWNER"
    assert any(r.startswith("dag_schedule_or_pool_change:") for r in res_pool.owner_reasons)

    for shared_path in (
        "dags/utils/proxy_traffic.py",
        "scripts/proxy_filter/filter_proxy.py",
    ):
        res_shared = mod.classify_diff([shared_path], "")
        assert res_shared.verdict == "NEEDS_OWNER"
        assert f"shared_core_change: {shared_path}" in res_shared.owner_reasons

    # Unrelated source helper in dags/utils stays NO_SOURCE_CHANGES
    res_other = mod.classify_diff(["dags/utils/fbref_pipeline_tasks.py"], "")
    assert res_other.verdict == "NO_SOURCE_CHANGES"
