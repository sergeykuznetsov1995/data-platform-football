"""Cross-contour `.airflowignore` DagBag isolation tests (`ADL-P0-04`).

Verifies that:
1. All six `.airflowignore` files (`dags/`, `sofascore`, `fotmob`, `transfermarkt`, `whoscored`,
   `espn`) use pure RE2-compatible patterns (no lookaheads/backreferences, no inline `#`).
2. Every isolated contour (`sofascore`, `fotmob`, `transfermarkt`, `whoscored`, `espn`) admits
   ONLY its exact allow-listed files and blocks all support subdirectories, mutations, prefixes,
   suffixes, and synthetic future foreign DAGs.
3. Every `dags/dag_*.py` file in the repository belongs to EXACTLY ONE scheduler across
   `{shared, sofascore, fotmob, transfermarkt, whoscored}` (zero duplicates, zero orphans).
4. Shared `dags/.airflowignore` prunes all support directories (`configs`, `plugins`, `scripts`,
   `sql`, `utils`, `__pycache__`) and legacy removed WhoScored scripts (`6` `import_error` sources).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]

SHARED_IGNORE = ROOT / "dags" / ".airflowignore"
SOFASCORE_IGNORE = ROOT / "deploy" / "sofascore" / ".airflowignore"
FOTMOB_IGNORE = ROOT / "deploy" / "fotmob" / "isolated.airflowignore"
TRANSFERMARKT_IGNORE = ROOT / "deploy" / "transfermarkt" / ".airflowignore"
WHOSCORED_IGNORE = ROOT / "deploy" / "whoscored" / ".airflowignore"
ESPN_IGNORE = ROOT / "deploy" / "espn" / "dags" / ".airflowignore"

ALL_IGNORES: dict[str, Path] = {
    "shared": SHARED_IGNORE,
    "sofascore": SOFASCORE_IGNORE,
    "fotmob": FOTMOB_IGNORE,
    "transfermarkt": TRANSFERMARKT_IGNORE,
    "whoscored": WHOSCORED_IGNORE,
    "espn": ESPN_IGNORE,
}

SOFASCORE_ALLOWED = {
    "dag_ingest_sofascore.py",
    "dag_backfill_sofascore_all_mens.py",
    "dag_refresh_sofascore_all_mens.py",
    "dag_players_sofascore_all_mens.py",
    "dag_sofascore_manifest_maintenance.py",
    "dag_sofascore_schedule_maintenance.py",
    "dag_replay_sofascore_raw.py",
}

FOTMOB_ALLOWED = {
    "dag_ingest_fotmob.py",
    "dag_orchestrate_fotmob.py",
    "dag_collect_fotmob_players.py",
    "dag_refresh_fotmob.py",
    "dag_backfill_fotmob.py",
    "dag_trigger_fotmob_daily.py",
    "dag_refresh_fotmob_c1.py",
}

TRANSFERMARKT_ALLOWED = {
    "__init__.py",
    "dag_ingest_transfermarkt.py",
    "dag_discover_transfermarkt_registry.py",
    "dag_backfill_transfermarkt.py",
    "dag_transform_transfermarkt_silver.py",
    "dag_ingest_transfermarkt_achievements.py",
    "dag_ingest_transfermarkt_referees.py",
    "dag_backfill_transfermarkt_referees.py",
    "dag_dq_transfermarkt_referees.py",
}

WHOSCORED_ALLOWED = {
    "dag_ingest_whoscored.py",
    "dag_backfill_whoscored.py",
}

ESPN_ALLOWED = {
    "dag_espn_current.py",
    "dag_espn_history.py",
}

ISOLATED_CONTOURS: dict[str, tuple[Path, Path, set[str]]] = {
    "sofascore": (SOFASCORE_IGNORE, ROOT / "dags", SOFASCORE_ALLOWED),
    "fotmob": (FOTMOB_IGNORE, ROOT / "dags", FOTMOB_ALLOWED),
    "transfermarkt": (TRANSFERMARKT_IGNORE, ROOT / "dags", TRANSFERMARKT_ALLOWED),
    "whoscored": (WHOSCORED_IGNORE, ROOT / "dags", WHOSCORED_ALLOWED),
    "espn": (ESPN_IGNORE, ROOT / "deploy" / "espn" / "dags", ESPN_ALLOWED),
}


def _load_airflow_patterns(ignore_path: Path) -> list[re.Pattern[str]]:
    """Parse `.airflowignore` lines using Airflow's exact `re.sub(r'\\s*#.*', '', line)` rule."""
    compiled: list[re.Pattern[str]] = []
    for raw_line in ignore_path.read_text(encoding="utf-8").splitlines():
        pattern_line = re.sub(r"\s*#.*", "", raw_line)
        if pattern_line:
            compiled.append(re.compile(pattern_line))
    assert compiled, f"{ignore_path} produced zero active ignore patterns"
    return compiled


def _airflow_is_ignored(rel_path: str, patterns: list[re.Pattern[str]]) -> bool:
    """Simulate Airflow `find_path_from_directory` directory pruning + file matching."""
    parts = Path(rel_path).parts
    # Airflow tests each parent directory prefix (without trailing slash) during os.walk pruning.
    for depth in range(1, len(parts)):
        dir_rel = "/".join(parts[:depth])
        if any(p.search(dir_rel) for p in patterns):
            return True
    return any(p.search(rel_path) for p in patterns)


def _tracked_py_files(folder: Path) -> list[str]:
    rel_folder = folder.relative_to(ROOT)
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", str(rel_folder)],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    prefix = f"{rel_folder.as_posix()}/"
    return sorted(line[len(prefix) :] for line in out if line.startswith(prefix) and line.endswith(".py"))


@pytest.mark.unit
@pytest.mark.parametrize(("name", "path"), sorted(ALL_IGNORES.items()))
def test_all_airflowignores_are_pure_re2_without_lookaheads_or_inline_hashes(name: str, path: Path) -> None:
    assert path.is_file(), f"missing {name}: {path}"
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        assert raw == raw.strip(), f"{path}:{lineno}: leading/trailing whitespace is literal in Airflow RE2"
        assert "#" not in raw, f"{path}:{lineno}: inline '#' gets truncated by Airflow comment parser"
        for forbidden in ("(?!", "(?=", "(?<!", "(?<=", r"\Z", "(?P=", "(?(", "(?>", "*+", "++", "?+"):
            assert forbidden not in raw, f"{path}:{lineno}: RE2 forbids construct {forbidden!r}"
        assert not re.search(r"\\[1-9]", raw), f"{path}:{lineno}: RE2 forbids backreferences"
        re.compile(raw)


@pytest.mark.unit
@pytest.mark.parametrize(("contour", "spec"), sorted(ISOLATED_CONTOURS.items()))
def test_isolated_contours_expose_exact_whitelist_and_block_all_mutations_and_future_dags(
    contour: str,
    spec: tuple[Path, Path, set[str]],
) -> None:
    ignore_path, dag_dir, allowed = spec
    patterns = _load_airflow_patterns(ignore_path)
    tracked = _tracked_py_files(dag_dir)
    visible = {rel for rel in tracked if not _airflow_is_ignored(rel, patterns)}
    assert visible == allowed, f"{contour}: visible={sorted(visible)} != allowed={sorted(allowed)}"

    # Support directories (both bare dir name in os.walk and nested file paths) must be ignored.
    for support_dir in ("configs", "plugins", "scripts", "sql", "utils", "__pycache__"):
        assert _airflow_is_ignored(support_dir, patterns), f"{contour} failed to prune {support_dir}"
        assert _airflow_is_ignored(f"{support_dir}/probe.py", patterns), f"{contour} leaked {support_dir}/probe.py"

    # Synthetic future foreign DAGs (including same-source prefix traps) must all be blocked.
    synthetic_foreign = (
        "dag_new_future_source.py",
        "dag_reparse_fbref.py",
        "dag_fbref_stage_janitor.py",
        "dag_ingest_transfermarkt_achievements.py",
        "dag_transform_clubelo_silver.py",
        "dag_sofascore_extra_unapproved.py",
        "dag_fotmob_extra_unapproved.py",
        "dag_transfermarkt_extra_unapproved.py",
        "dag_whoscored_extra_unapproved.py",
        "dag_espn_extra_unapproved.py",
    )
    for cand in synthetic_foreign:
        if cand not in allowed:
            assert _airflow_is_ignored(cand, patterns), f"{contour} leaked future DAG {cand}"

    # Exhaustive prefix, suffix, and 1-char mutation checks on every allowed filename.
    for word in sorted(allowed):
        assert not _airflow_is_ignored(word, patterns)
        for i in range(len(word)):
            prefix = word[:i]
            if prefix not in allowed:
                assert _airflow_is_ignored(prefix, patterns), f"{contour} leaked prefix {prefix!r}"
            replacement = "z" if word[i] != "z" else "q"
            mutated = word[:i] + replacement + word[i + 1 :]
            if mutated not in allowed:
                assert _airflow_is_ignored(mutated, patterns), f"{contour} leaked mutation {mutated!r}"
        for suffix in (".pyc", ".bak", "~", "_v2.py", "/evil.py"):
            assert _airflow_is_ignored(word + suffix, patterns), f"{contour} leaked suffix {word + suffix!r}"


@pytest.mark.unit
def test_every_root_dag_belongs_to_exactly_one_scheduler_and_shared_hides_legacy_errors() -> None:
    schedulers = {
        "shared": _load_airflow_patterns(SHARED_IGNORE),
        "sofascore": _load_airflow_patterns(SOFASCORE_IGNORE),
        "fotmob": _load_airflow_patterns(FOTMOB_IGNORE),
        "transfermarkt": _load_airflow_patterns(TRANSFERMARKT_IGNORE),
        "whoscored": _load_airflow_patterns(WHOSCORED_IGNORE),
    }
    root_dags = sorted(p.name for p in (ROOT / "dags").glob("dag_*.py"))
    assert root_dags, "expected root DAG files in dags/"

    for dag_file in root_dags:
        owners = [
            sched_name
            for sched_name, patterns in schedulers.items()
            if not _airflow_is_ignored(dag_file, patterns)
        ]
        assert len(owners) == 1, (
            f"{dag_file} must belong to exactly 1 scheduler, got {owners}"
        )

    # Shared scheduler must prune all support dirs and all 6 legacy WhoScored import_error files.
    shared_patterns = schedulers["shared"]
    for legacy_err_rel in (
        "dag_backup_whoscored_storage.py",
        "dag_canary_whoscored_proxy.py",
        "scripts/run_whoscored_backfill_item.py",
        "scripts/run_whoscored_scraper.py",
        "scripts/whoscored_production_issuance.py",
        "scripts/whoscored_proxy_runtime.py",
        "plugins/whoscored_bootstrap_timetable.py",
        "utils/config.py",
        "sql/silver/sofascore_matches.sql",
        "configs/transfermarkt/standing_approval_policy.json",
    ):
        assert _airflow_is_ignored(legacy_err_rel, shared_patterns), (
            f"shared scheduler failed to ignore {legacy_err_rel}"
        )


@pytest.mark.unit
def test_postdeploy_and_fotmob_drift_guards_parse_and_check_foreign_dags() -> None:
    sofascore_postdeploy = ROOT / "deploy" / "sofascore" / "postdeploy_checks.sh"
    fotmob_auto = ROOT / "deploy" / "fotmob" / "auto_deliver.sh"
    subprocess.run(["bash", "-n", str(sofascore_postdeploy)], check=True)
    subprocess.run(["bash", "-n", str(fotmob_auto)], check=True)
    assert "dag_id NOT IN ($CONTOUR_DAGS_SQL)" in sofascore_postdeploy.read_text(encoding="utf-8")
    assert "$TREE/deploy/fotmob/isolated.airflowignore" in fotmob_auto.read_text(encoding="utf-8")
