"""Unit tests for deploy/shared/safe_auto_deliver_guard.py."""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / "deploy" / "shared" / "safe_auto_deliver_guard.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("shared_safe_auto_deliver_guard", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["shared_safe_auto_deliver_guard"] = module
    spec.loader.exec_module(module)
    return module


mod = _load_module()
GIT = shutil.which("git")


def test_all_eight_sources_registered():
    assert set(mod.KNOWN_SOURCES) == {
        "clubelo",
        "espn",
        "fbref",
        "fotmob",
        "sofascore",
        "transfermarkt",
        "understat",
        "whoscored",
    }


@pytest.mark.parametrize(
    ("source", "safe_path"),
    [
        ("sofascore", "scrapers/sofascore/live_capture.py"),
        ("transfermarkt", "scrapers/transfermarkt/client.py"),
        ("fotmob", "scrapers/fotmob/client.py"),
        ("espn", "scrapers/espn/client.py"),
        ("espn", "deploy/espn/dags/dag_espn_refresh.py"),
        ("whoscored", "scrapers/whoscored/service.py"),
        ("fbref", "scrapers/fbref/scraper.py"),
        ("clubelo", "scrapers/clubelo/client.py"),
        ("understat", "scrapers/understat/client.py"),
    ],
)
def test_contract_preserving_bugfix_is_auto_safe_across_sources(source: str, safe_path: str):
    diff_text = (
        f"diff --git a/{safe_path} b/{safe_path}\n"
        f"--- a/{safe_path}\n"
        f"+++ b/{safe_path}\n"
        "@@ -10,1 +10,2 @@\n"
        "+    logger.debug('ok')\n"
    )
    res = mod.classify_diff([safe_path, "docs/operations/README.md"], diff_text, source=source)
    assert res.verdict == "AUTO_SAFE"
    assert res.owner_reasons == []
    assert safe_path in res.source_paths


def test_foreign_source_and_foreign_dag_utils_return_no_source_changes():
    res = mod.classify_diff(
        [
            "scrapers/fbref/scraper.py",
            "dags/utils/fbref_pipeline_tasks.py",
            "docs/operations/README.md",
        ],
        "",
        source="sofascore",
    )
    assert res.verdict == "NO_SOURCE_CHANGES"
    assert res.source_paths == []


@pytest.mark.parametrize("source", ["sofascore", "transfermarkt", "fotmob"])
@pytest.mark.parametrize(
    "shared_path",
    [
        "scrapers/base/trino_manager.py",
        "scrapers/utils/proxy_manager.py",
        "scrapers/schemas/common.py",
        "dags/utils/proxy_traffic.py",
        "deploy/shared/safe_auto_deliver_guard.py",
        "configs/medallion/competitions.yaml",
        "scripts/proxy_filter/filter_proxy.py",
        "scripts/proxy_filter/budget.py",
        "scripts/flaresolverr_extended.py",
    ],
)
def test_whole_tree_contours_hold_on_shared_core_changes(source: str, shared_path: str):
    res = mod.classify_diff([shared_path], "", source=source)
    assert res.verdict == "NEEDS_OWNER"
    assert f"shared_core_change: {shared_path}" in res.owner_reasons


def test_espn_and_whoscored_ignore_undeployed_platform_paths_but_hold_deployed_shared_core():
    # Unrelated platform commits skipped by ESPN / WhoScored must not poison accepted..master
    res_espn_skip = mod.classify_diff(
        [
            "deploy/shared/safe_auto_deliver_guard.py",
            "dags/utils/proxy_traffic.py",
            "configs/medallion/team_aliases.yaml",
            "compose.yaml",
            "scrapers/espn/helper.py",
        ],
        "",
        source="espn",
    )
    assert res_espn_skip.verdict == "AUTO_SAFE"

    res_espn_shared = mod.classify_diff(["scrapers/base/trino_manager.py"], "", source="espn")
    assert res_espn_shared.verdict == "NEEDS_OWNER"

    res_ws_skip = mod.classify_diff(
        [
            "deploy/shared/safe_auto_deliver_guard.py",
            "compose.yaml",
            "requirements-ci.txt",
            "scrapers/whoscored/service.py",
        ],
        "",
        source="whoscored",
    )
    assert res_ws_skip.verdict == "AUTO_SAFE"

    res_ws_shared = mod.classify_diff(["dags/utils/proxy_traffic.py"], "", source="whoscored")
    assert res_ws_shared.verdict == "NEEDS_OWNER"


@pytest.mark.parametrize("source", ["clubelo", "understat"])
def test_overlay_contours_ignore_unowned_shared_core_files(source: str):
    res = mod.classify_diff(
        ["scrapers/base/trino_manager.py", "dags/utils/proxy_traffic.py"],
        "",
        source=source,
    )
    assert res.verdict == "NO_SOURCE_CHANGES"
    assert res.owner_reasons == []


@pytest.mark.parametrize(
    ("source", "changed_path", "diff_text", "expected_reason_prefix"),
    [
        (
            "sofascore",
            "scrapers/sofascore/manifest.py",
            (
                "diff --git a/scrapers/sofascore/manifest.py b/scrapers/sofascore/manifest.py\n"
                "--- a/scrapers/sofascore/manifest.py\n"
                "+++ b/scrapers/sofascore/manifest.py\n"
                "@@ -42,0 +43,1 @@\n"
                '+        pa.field("post_shot_xg", pa.float64()),\n'
            ),
            "manifest_schema_change:",
        ),
        (
            "sofascore",
            "dags/dag_refresh_sofascore_all_mens.py",
            (
                "diff --git a/dags/dag_refresh_sofascore_all_mens.py b/dags/dag_refresh_sofascore_all_mens.py\n"
                "--- a/dags/dag_refresh_sofascore_all_mens.py\n"
                "+++ b/dags/dag_refresh_sofascore_all_mens.py\n"
                "@@ -12,1 +12,0 @@\n"
                '---pool="sofascore_live_pool"\n'
            ),
            "dag_schedule_or_pool_change:",
        ),
        (
            "transfermarkt",
            "scrapers/transfermarkt/section_contracts.py",
            "",
            "schema_or_contract_change:",
        ),
        (
            "fotmob",
            "scrapers/fotmob/catalog_contract.py",
            "",
            "schema_or_contract_change:",
        ),
        (
            "espn",
            "configs/espn/transport_policy.json",
            "",
            "budget_or_rate_policy_change:",
        ),
        (
            "espn",
            "deploy/espn/pools.json",
            "",
            "deploy_recipe_or_env_change:",
        ),
        (
            "whoscored",
            "scrapers/whoscored/runtime_contract.lock",
            "",
            "schema_or_contract_change:",
        ),
        (
            "clubelo",
            "dags/dag_transform_clubelo_silver.py",
            "",
            "silver_or_transform_change:",
        ),
        (
            "clubelo",
            "deploy/clubelo/auto_deliver.sh",
            "",
            "deploy_recipe_or_env_change:",
        ),
        (
            "understat",
            "scrapers/understat/contracts.py",
            "",
            "schema_or_contract_change:",
        ),
        (
            "understat",
            "scrapers/understat/manifest.py",
            (
                "diff --git a/scrapers/understat/manifest.py b/scrapers/understat/manifest.py\n"
                "@@ -10,0 +11,1 @@\n"
                '+    pa.field("xg_chain", pa.float64()),\n'
            ),
            "manifest_schema_change:",
        ),
        (
            "understat",
            "scrapers/understat/service.py",
            (
                "diff --git a/scrapers/understat/service.py b/scrapers/understat/service.py\n"
                "@@ -5,1 +5,1 @@\n"
                '+    conn.execute("ALTER TABLE bronze.understat_shots ADD COLUMN foo VARCHAR")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
    ],
)
def test_blindspot_and_source_specific_needs_owner_triggers(
    source: str,
    changed_path: str,
    diff_text: str,
    expected_reason_prefix: str,
):
    res = mod.classify_diff([changed_path], diff_text, source=source)
    assert res.verdict == "NEEDS_OWNER"
    assert any(r.startswith(expected_reason_prefix) for r in res.owner_reasons), res.owner_reasons


def _write_gh_stub(bin_dir: Path, check_runs_json: str, status_json: str = '{"state":"pending","statuses":[]}', rc: int = 0) -> Path:
    gh_path = bin_dir / "gh"
    checks_file = bin_dir / "checks.json"
    status_file = bin_dir / "status.json"
    checks_file.write_text(check_runs_json, encoding="utf-8")
    status_file.write_text(status_json, encoding="utf-8")
    gh_path.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"if [[ {rc} -ne 0 ]]; then echo 'gh api boom' >&2; exit {rc}; fi\n"
        'endpoint="${2:-}"\n'
        'if [[ "$endpoint" == *"/check-runs"* ]]; then\n'
        f'  cat "{checks_file}"\n'
        'elif [[ "$endpoint" == *"/status"* ]]; then\n'
        f'  cat "{status_file}"\n'
        "else\n"
        "  echo 'unexpected endpoint' >&2; exit 1\n"
        "fi\n",
        encoding="utf-8",
    )
    os.chmod(gh_path, 0o755)
    return gh_path


def test_verify_commit_ci_green_with_empty_statuses_and_rerun_dedup(tmp_path: Path):
    sha = "a" * 40
    gh_bin = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 3,
                "check_runs": [
                    {"id": 101, "name": "unit-suite", "status": "completed", "conclusion": "failure"},
                    {"id": 205, "name": "unit-suite", "status": "completed", "conclusion": "success"},
                    {"id": 300, "name": "nightly-unit-suite", "status": "in_progress", "conclusion": None},
                ],
            }
        ),
    )
    ci = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_bin))
    assert ci.verdict == "CI_GREEN"
    assert ci.reasons == []


def test_verify_commit_ci_pending_when_required_check_in_progress_or_missing(tmp_path: Path):
    sha = "b" * 40
    gh_bin = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 10, "name": "unit-suite", "status": "in_progress", "conclusion": None},
                ],
            }
        ),
    )
    ci = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_bin))
    assert ci.verdict == "CI_PENDING"
    assert any("unit-suite" in r for r in ci.reasons)


def test_verify_commit_ci_failed_on_nightly_failure_or_status_failure(tmp_path: Path):
    sha = "c" * 40
    gh_bin = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 2,
                "check_runs": [
                    {"id": 10, "name": "unit-suite", "status": "completed", "conclusion": "success"},
                    {"id": 11, "name": "nightly-unit-suite", "status": "completed", "conclusion": "failure"},
                ],
            }
        ),
    )
    ci = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_bin))
    assert ci.verdict == "CI_FAILED"
    assert any("nightly-unit-suite" in r for r in ci.reasons)

    gh_status_fail = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 10, "name": "unit-suite", "status": "completed", "conclusion": "success"},
                ],
            }
        ),
        status_json=json.dumps({"state": "failure", "statuses": [{"context": "sec-scan", "state": "failure"}]}),
    )
    ci2 = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_status_fail))
    assert ci2.verdict == "CI_FAILED"
    assert any("sec-scan" in r for r in ci2.reasons)


def test_verify_commit_ci_fails_closed_on_api_error_or_short_sha(tmp_path: Path):
    gh_err = _write_gh_stub(tmp_path, "{}", rc=1)
    ci = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", "d" * 40, gh_bin=str(gh_err))
    assert ci.verdict == "CI_ERROR"

    ci_short = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", "deadbeef", gh_bin=str(gh_err))
    assert ci_short.verdict == "CI_ERROR"


@pytest.mark.skipif(GIT is None, reason="git not available")
def test_cli_state_persistence_owner_approval_and_ci_enforcement(tmp_path: Path, capsys):
    repo = tmp_path / "repo"
    state_dir = tmp_path / "state"
    bin_dir = tmp_path / "bin"
    repo.mkdir()
    state_dir.mkdir()
    bin_dir.mkdir()

    subprocess.run(["git", "init", "-q", "-b", "master", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@e.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "remote", "add", "origin", "https://github.com/sergeykuznetsov1995/data-platform-football.git"],
        check=True,
    )

    (repo / "configs" / "espn").mkdir(parents=True)
    (repo / "configs" / "espn" / "transport_policy.json").write_text('{"rps": 1}\n', encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "base"], check=True)
    base_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    (repo / "configs" / "espn" / "transport_policy.json").write_text('{"rps": 2}\n', encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "policy bump"], check=True)
    target_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    gh_green = _write_gh_stub(
        bin_dir,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 1, "name": "unit-suite", "status": "completed", "conclusion": "success"},
                ],
            }
        ),
    )

    # 1. Without owner approval -> rc=10 and espn-needs-owner.json persisted
    rc_hold = mod.main(
        [
            "--source",
            "espn",
            "--repo",
            str(repo),
            "--prod-sha",
            base_sha,
            "--target-sha",
            target_sha,
            "--state-dir",
            str(state_dir),
            "--check-ci",
            "--gh-bin",
            str(gh_green),
            "--json",
        ]
    )
    assert rc_hold == 10
    _ = capsys.readouterr()
    queue_path = state_dir / "espn-needs-owner.json"
    saved = json.loads(queue_path.read_text(encoding="utf-8"))
    assert saved["needs_owner"] is True
    assert saved["verdict"] == "NEEDS_OWNER"
    assert saved["target_sha"] == target_sha

    # 2. Owner approval marker upgrades to OWNER_APPROVED, but red CI still blocks with rc=12!
    (state_dir / f"espn-owner-approved-{target_sha}").touch()
    gh_red = _write_gh_stub(
        bin_dir,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 2, "name": "unit-suite", "status": "completed", "conclusion": "failure"},
                ],
            }
        ),
    )
    rc_red = mod.main(
        [
            "--source",
            "espn",
            "--repo",
            str(repo),
            "--prod-sha",
            base_sha,
            "--target-sha",
            target_sha,
            "--state-dir",
            str(state_dir),
            "--check-ci",
            "--gh-bin",
            str(gh_red),
            "--json",
        ]
    )
    assert rc_red == 12
    _ = capsys.readouterr()
    saved_red = json.loads(queue_path.read_text(encoding="utf-8"))
    assert saved_red["verdict"] == "OWNER_APPROVED"
    assert saved_red["ci_verdict"] == "CI_FAILED"
    assert saved_red["needs_owner"] is True

    # 3. With green CI + owner approval -> rc=0 and needs_owner cleared
    gh_green2 = _write_gh_stub(
        bin_dir,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {"id": 3, "name": "unit-suite", "status": "completed", "conclusion": "success"},
                ],
            }
        ),
    )
    rc_ok = mod.main(
        [
            "--source",
            "espn",
            "--repo",
            str(repo),
            "--prod-sha",
            base_sha,
            "--target-sha",
            target_sha,
            "--state-dir",
            str(state_dir),
            "--check-ci",
            "--gh-bin",
            str(gh_green2),
            "--json",
        ]
    )
    assert rc_ok == 0
    out_ok = json.loads(capsys.readouterr().out)
    assert out_ok["verdict"] == "OWNER_APPROVED"
    assert out_ok["ci_verdict"] == "CI_GREEN"
    assert not queue_path.exists()


def test_review_regressions_policies_schemas_spaces_pagination_and_symlinks(tmp_path: Path):
    # 1. Transfermarkt dags/configs/transfermarkt/*_policy.json & Bronze schemas across sources
    res_tm_pol = mod.classify_diff(
        ["dags/configs/transfermarkt/standing_approval_policy.json"],
        "",
        source="transfermarkt",
    )
    assert res_tm_pol.verdict == "NEEDS_OWNER"
    assert "budget_or_rate_policy_change: dags/configs/transfermarkt/standing_approval_policy.json" in res_tm_pol.owner_reasons

    res_clubelo_schema = mod.classify_diff(
        ["scrapers/clubelo/daily.py"],
        (
            "diff --git a/scrapers/clubelo/daily.py b/scrapers/clubelo/daily.py\n"
            "+++ b/scrapers/clubelo/daily.py\n"
            "@@ -10,0 +11,1 @@\n"
            "+SNAPSHOT_SCHEMA = []\n"
        ),
        source="clubelo",
    )
    assert res_clubelo_schema.verdict == "NEEDS_OWNER"
    assert "manifest_schema_change: scrapers/clubelo/daily.py" in res_clubelo_schema.owner_reasons

    res_understat_enrichment = mod.classify_diff(
        ["scrapers/understat/enrichment.py"],
        (
            "diff --git a/scrapers/understat/enrichment.py b/scrapers/understat/enrichment.py\n"
            "+++ b/scrapers/understat/enrichment.py\n"
            "@@ -5,0 +6,1 @@\n"
            "+CONTRACT = EnrichmentTableContract()\n"
        ),
        source="understat",
    )
    assert res_understat_enrichment.verdict == "NEEDS_OWNER"
    assert "manifest_schema_change: scrapers/understat/enrichment.py" in res_understat_enrichment.owner_reasons

    res_espn_schema = mod.classify_diff(["scrapers/espn/bronze_schema.py"], "", source="espn")
    assert res_espn_schema.verdict == "NEEDS_OWNER"
    assert "schema_or_contract_change: scrapers/espn/bronze_schema.py" in res_espn_schema.owner_reasons

    # 2. Paths with spaces and C-quoted UTF-8 paths do not skip dangerous-diff scanning
    spaced = "scrapers/sofascore/my helper.py"
    res_spaced = mod.classify_diff(
        [spaced],
        (
            f"diff --git a/{spaced} b/{spaced}\n"
            f"--- a/{spaced}\n"
            f"+++ b/{spaced}\n"
            "@@ -1 +1 @@\n"
            '+PARSER_VERSION = "v99"\n'
        ),
        source="sofascore",
    )
    assert res_spaced.verdict == "NEEDS_OWNER"
    assert f"version_or_schema_bump: {spaced}" in res_spaced.owner_reasons

    c_quoted = '"scrapers/sofascore/\\321\\202\\320\\265\\321\\201\\321\\202.py"'
    res_c_quoted = mod.classify_diff([c_quoted], "", source="sofascore")
    assert res_c_quoted.verdict == "AUTO_SAFE"
    assert "scrapers/sofascore/тест.py" in res_c_quoted.source_paths

    # 3. Multi-page check-runs pagination & strict /status validation
    sha = "e" * 40
    bin_dir = tmp_path / "paginated_bin"
    bin_dir.mkdir()
    gh_paged = bin_dir / "gh"
    gh_paged.write_text(
        "#!/usr/bin/env bash\n"
        'endpoint="${2:-}"\n'
        'if [[ "$endpoint" == *"check-runs?per_page=100&page=2"* ]]; then\n'
        '  echo \'{"total_count":2,"check_runs":[{"id":2,"name":"fotmob-ci","status":"completed","conclusion":"failure"}]}\'\n'
        'elif [[ "$endpoint" == *"check-runs?per_page=100"* ]]; then\n'
        '  echo \'{"total_count":2,"check_runs":[{"id":1,"name":"unit-suite","status":"completed","conclusion":"success"}]}\'\n'
        'elif [[ "$endpoint" == *"/status"* ]]; then\n'
        '  echo \'{"state":"pending","total_count":0,"statuses":[]}\'\n'
        "fi\n",
        encoding="utf-8",
    )
    os.chmod(gh_paged, 0o755)
    ci_paged = mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_paged))
    assert ci_paged.verdict == "CI_FAILED"
    assert any("fotmob-ci" in r for r in ci_paged.reasons)

    gh_bad_status = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [{"id": 1, "name": "unit-suite", "status": "completed", "conclusion": "success"}],
            }
        ),
        status_json=json.dumps({"state": "pending", "statuses": None}),
    )
    assert (
        mod.verify_commit_ci("sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_bad_status)).verdict
        == "CI_ERROR"
    )

    gh_unknown_status_state = _write_gh_stub(
        tmp_path,
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [{"id": 1, "name": "unit-suite", "status": "completed", "conclusion": "success"}],
            }
        ),
        status_json=json.dumps({"state": "weird", "statuses": [{"context": "custom-gate", "state": "weird"}]}),
    )
    assert (
        mod.verify_commit_ci(
            "sergeykuznetsov1995/data-platform-football", sha, gh_bin=str(gh_unknown_status_state)
        ).verdict
        == "CI_FAILED"
    )

    # 4. Symlink defenses on state_dir, <source>-needs-owner.json, and <source>-owner-approved-<sha>
    real_dir = tmp_path / "real_state"
    real_dir.mkdir()
    victim = real_dir / "accepted"
    victim.touch()

    link_dir = tmp_path / "link_state"
    link_dir.symlink_to(real_dir)
    with pytest.raises(RuntimeError, match="symlink"):
        mod._validate_state_dir(link_dir)

    forged_approval = real_dir / f"espn-owner-approved-{sha}"
    forged_approval.symlink_to(victim)
    with pytest.raises(RuntimeError, match="symlink"):
        mod._has_owner_approval(real_dir, "espn", sha)
    forged_approval.unlink()

    redirected_queue = real_dir / "espn-needs-owner.json"
    redirected_queue.symlink_to(victim)
    dummy_decision = mod.GuardDecision(
        verdict="AUTO_SAFE",
        source="espn",
        prod_sha=sha,
        target_sha=sha,
        source_paths=[],
        owner_reasons=[],
    )
    with pytest.raises(RuntimeError, match="symlink"):
        mod._persist_owner_queue_state(real_dir, dummy_decision)
    assert victim.exists(), "victim file inside state_dir must never be unlinked or overwritten via symlink"


def test_uppercase_schedule_and_pool_constants_trigger_needs_owner():
    espn_dag = "deploy/espn/dags/dag_espn_current.py"
    diff_text = (
        f"diff --git a/{espn_dag} b/{espn_dag}\n"
        f"--- a/{espn_dag}\n"
        f"+++ b/{espn_dag}\n"
        "@@ -29,2 +29,2 @@\n"
        '-SCHEDULE = "0 0,6,12,18 * * *"\n'
        '+SCHEDULE = "20 1,7,13,19 * * *"\n'
    )
    res = mod.classify_diff([espn_dag], diff_text, source="espn")
    assert res.verdict == "NEEDS_OWNER"
    assert f"dag_schedule_or_pool_change: {espn_dag}" in res.owner_reasons


def test_source_silver_and_gold_utils_trigger_silver_or_transform_change():
    clubelo_silver = "dags/utils/clubelo_silver_tasks.py"
    diff_text = (
        f"diff --git a/{clubelo_silver} b/{clubelo_silver}\n"
        f"--- a/{clubelo_silver}\n"
        f"+++ b/{clubelo_silver}\n"
        "@@ -40,1 +40,2 @@\n"
        '+    trino_user="airflow",\n'
    )
    res = mod.classify_diff([clubelo_silver], diff_text, source="clubelo")
    assert res.verdict == "NEEDS_OWNER"
    assert f"silver_or_transform_change: {clubelo_silver}" in res.owner_reasons
