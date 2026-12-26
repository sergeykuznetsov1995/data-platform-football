#!/usr/bin/env python3
"""Select the unit tests affected by a diff (issue #2244).

Deterministic "diff -> affected test files" selector used by the focused-test
rule in AGENTS.md ("Проверка и сдача") and TESTING.md. Conservative by design:
any doubt escalates to a FULL verdict (run the whole local unit suite).

Mapping convention (basename stem search across all of tests/unit, because
test layout is cross-directory, e.g. dags/scripts/run_sofascore_scraper.py ->
tests/unit/scrapers/test_run_sofascore_scraper.py):

    scrapers/<src>/<module>.py             -> source-scoped test_<src>_<module>.py /
                                              source-wide tests for SOURCE_WIDE_SCRAPERS
    dags/dag_<name>.py                     -> tests/unit/dags/test_dag_<name>.py (+extras)
    dags/utils/<module>.py                 -> tests/unit/**/test_<module>*.py
    dags/scripts/<x>.py                    -> tests/unit/**/test_<x>*.py (+src fallback)
    scripts/<x>.py                         -> tests/unit/scripts/test_<x>*.py (+src fallback)
    dags/sql/**/<x>.sql[.j2]               -> tests/unit/sql/test_<x>_*.py
    tests/fixtures/<src>/**                -> tests/unit/**/*<src>*.py
    configs/<src>/**                       -> tests/unit/**/*<src>*.py + tournament_source_ids
    configs/openmetadata/descriptions/<layer>_<src>_*.yaml -> tests/unit/**/*<src>*.py
    deploy/<src>/**/*.{py,sh,patch,sql*}   -> tests/unit/**/*<src>*.py

CLI contract:
    --base REF    explicit diff base (three-dot diff semantics)
    --head REF    diff head (default HEAD)
    --worktree    diff <base> against the working tree (staged+unstaged);
                  untracked files are NOT visible (use `git add -N .` first)
    --files ...   explicit changed-path list; git is not invoked at all
    --json        machine-readable verdict (status/tests/full_triggers/base/head)
    --pytest-args print arguments for pytest; a FULL verdict prints "tests/unit"

Exit codes: 0 verdict emitted (FULL is a verdict, not an error);
2 usage error; 3 git/diff failure (not a repo, bad ref, no merge-base).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
TESTS_UNIT = "tests/unit"

# FULL escalation reasons (stable identifiers; tests assert on them).
R_CONFTEST = "conftest"
R_PYTEST_CONFIG = "pytest-config"
R_REQUIREMENTS = "requirements"
R_SCRAPER_BASE = "scraper-base"
R_SCRAPER_SHARED_UTILS = "scraper-shared-utils"
R_PACKAGE_INIT = "package-init"
R_FIXTURES = "fixtures"
R_CONFIGS = "configs"
R_DAG_PLUGINS = "dag-plugins"
R_WORKFLOW = "workflow"
R_TEST_SELECTOR = "test-selector"
R_TESTS_NON_UNIT = "tests-non-unit"
R_SHORT_STEM = "short-stem"
R_NO_TEST_MAPPING = "no-test-mapping"
R_UNMAPPED_PATH = "unmapped-path"

KNOWN_SOURCES: tuple[str, ...] = (
    "clubelo",
    "espn",
    "fbref",
    "fotmob",
    "matchhistory",
    "sofascore",
    "sofifa",
    "sofifa_v2",
    "transfermarkt",
    "understat",
    "whoscored",
)

# Cross-source imports inside scrapers/<src>/ that must remain fail-closed (FULL).
CROSS_SOURCE_SHARED_MODULES: dict[str, str] = {
    "scrapers/whoscored/trino_budget.py": R_SCRAPER_SHARED_UTILS,
    "scrapers/fbref/browser_runtime.py": R_SCRAPER_SHARED_UTILS,
    "scrapers/fbref/control/store.py": R_SCRAPER_SHARED_UTILS,
}

# Sources whose scraper modules share tightly coupled unit/PyIceberg/golden-fixture
# tests and fit in a fast focused run (<1 min on xdist).
SOURCE_WIDE_SCRAPERS: frozenset[str] = frozenset({"sofifa_v2", "whoscored"})

# Cross-named unit tests that directly import or verify specific modules.
MODULE_EXTRA_TESTS: dict[str, tuple[str, ...]] = {
    "scrapers/sofifa_v2/contracts.py": (
        "tests/unit/scripts/test_coverage_report.py",
    ),
    "scrapers/whoscored/catalog.py": (
        "tests/unit/scripts/test_coverage_report.py",
    ),
    "scrapers/whoscored/service.py": (
        "tests/unit/scripts/test_flaresolverr_extended.py",
    ),
    "dags/dag_ingest_whoscored.py": (
        "tests/unit/dags/test_dag_whoscored_thin.py",
    ),
    "dags/dag_backfill_whoscored.py": (
        "tests/unit/dags/test_dag_whoscored_thin.py",
    ),
    "dags/scripts/run_whoscored_scraper.py": (
        "tests/unit/scrapers/test_whoscored_history_workers.py",
    ),
}

# Cross-named unit tests that directly load or render source-owned configs.
CONFIG_EXTRA_TESTS: dict[str, tuple[str, ...]] = {
    "fotmob": (
        "tests/unit/scrapers/test_silver_tasks.py",
        "tests/unit/sql/test_silver_dedup_hardening_464.py",
        "tests/unit/sql/test_xref_manager_sql.py",
        "tests/unit/sql/test_xref_match_sql.py",
        "tests/unit/sql/test_xref_referee_logic.py",
        "tests/unit/sql/test_xref_referee_sql.py",
        "tests/unit/sql/test_xref_team_sql.py",
        "tests/unit/utils/test_medallion_config.py",
    ),
    "sofascore": (
        "tests/unit/scripts/test_filter_proxy.py",
    ),
}


def _source_prefix(name: str) -> str | None:
    for src in sorted(KNOWN_SOURCES, key=len, reverse=True):
        if name == src or name.startswith(f"{src}_"):
            return src
    return None


def derive_stem(basename: str) -> str | None:
    """Strip known code suffixes; None when the basename is not code."""
    name = basename
    if name.endswith(".sql.j2"):
        name = name[: -len(".sql.j2")]
    elif name.endswith(".sql"):
        name = name[: -len(".sql")]
    elif name.endswith(".py"):
        name = name[: -len(".py")]
    elif name.endswith(".j2"):
        name = name[: -len(".j2")]
    else:
        return None
    return name


def _parts(path: str) -> list[str]:
    return [p for p in path.split("/") if p and p != "."]


def _openmetadata_source(parts: list[str]) -> str | None:
    """Return source for configs/openmetadata/descriptions/<layer>_<src>_*.yaml."""
    if (
        len(parts) == 4
        and parts[0] == "configs"
        and parts[1] == "openmetadata"
        and parts[2] == "descriptions"
        and parts[3].endswith((".yaml", ".yml"))
    ):
        name = parts[3]
        for layer in ("bronze_", "silver_"):
            if name.startswith(layer):
                return _source_prefix(name[len(layer) :])
    return None


def _is_other_source_test(test_path: str, src: str) -> bool:
    """True when test_path belongs to another KNOWN_SOURCES package, not src."""
    body = test_body(test_path)
    if _match_pattern(src).search(body):
        return False
    return any(
        other != src and _match_pattern(other).search(body)
        for other in KNOWN_SOURCES
    )


def classify(path: str) -> tuple[str, str]:
    """Map one changed path to a verdict component.

    Returns one of:
        ("full", reason)                escalate to the full local suite
        ("test", path)                  the changed path is itself a unit test file
        ("map", stem)                   search tests by basename stem
        ("map_source_module", src:stem) source-scoped search for scrapers/<src>/*.py
        ("map_config", src)             map source-owned configs/<src>/** + cross-named consumers
        ("none", "")                    documentation/process change; contributes nothing
    """
    parts = _parts(path)
    norm = "/".join(parts)
    basename = parts[-1] if parts else path

    if basename == "conftest.py":
        return "full", R_CONFTEST
    if norm == "pyproject.toml":
        return "full", R_PYTEST_CONFIG
    if basename.startswith("requirements") and (
        basename.endswith(".txt") or basename.endswith(".in")
    ):
        return "full", R_REQUIREMENTS
    if parts and parts[0] == "requirements":
        return "full", R_REQUIREMENTS
    if norm == "scripts/select_tests_by_diff.py":
        return "full", R_TEST_SELECTOR
    if len(parts) > 1 and parts[:2] == [".github", "workflows"]:
        return "full", R_WORKFLOW

    def under(prefix: str) -> bool:
        return len(parts) > 1 and parts[0] == prefix

    if under("scrapers") and "base" in parts[1:-1]:
        return "full", R_SCRAPER_BASE
    if under("scrapers") and "utils" in parts[1:-1]:
        return "full", R_SCRAPER_SHARED_UTILS
    if norm in CROSS_SOURCE_SHARED_MODULES:
        return "full", CROSS_SOURCE_SHARED_MODULES[norm]
    if basename == "__init__.py" and parts and parts[0] in (
        "scrapers",
        "dags",
        "scripts",
        "tests",
    ):
        return "full", R_PACKAGE_INIT
    if len(parts) >= 3 and parts[0] == "tests" and parts[1] == "fixtures":
        src = _source_prefix(parts[2])
        if src is not None:
            return "map", src
        if parts[2] == "identity":
            return "map", "identity"
        return "full", R_FIXTURES
    if "fixtures" in parts:
        return "full", R_FIXTURES
    if len(parts) >= 3 and parts[0] == "configs":
        if parts[1] == "identity":
            return "map", "identity"
        src = _source_prefix(parts[1])
        if src is not None:
            return "map_config", src
        om_src = _openmetadata_source(parts)
        if om_src is not None:
            return "map", om_src
        return "full", R_CONFIGS
    if parts and parts[0] == "identity":
        if basename.endswith((".py", ".yaml", ".yml", ".sql")):
            return "map", "identity"
        return "none", ""
    if parts and parts[0] == "configs":
        return "full", R_CONFIGS
    if under("dags") and "plugins" in parts[1:-1]:
        return "full", R_DAG_PLUGINS

    if (
        len(parts) > 1
        and parts[0] == "tests"
        and parts[1] == "unit"
        and basename.startswith("test_")
        and basename.endswith(".py")
    ):
        return "test", norm
    if parts and parts[0] == "tests":
        return "full", R_TESTS_NON_UNIT

    stem = derive_stem(basename)
    if stem is not None and (under("scrapers") or under("dags") or under("scripts")):
        # dags/sql/** is covered by under("dags"); a stem shorter than 4
        # characters matches too broadly (e.g. "x", "abc") -> FULL.
        if len(stem) < 4:
            return "full", R_SHORT_STEM
        if under("scrapers") and len(parts) >= 3 and parts[1] in KNOWN_SOURCES:
            return "map_source_module", f"{parts[1]}:{stem}"
        return "map", stem

    if parts and parts[0] in ("docs", ".github"):
        return "none", ""
    if basename.endswith(".md") or norm in ("LICENSE", ".gitignore"):
        return "none", ""

    if len(parts) >= 3 and parts[0] == "deploy":
        src = _source_prefix(parts[1])
        if (
            src is not None
            and basename not in ("__init__.py", "conftest.py")
            and basename.endswith((".py", ".sh", ".patch", ".sql", ".sql.j2"))
        ):
            return "map", src

    return "full", R_UNMAPPED_PATH


def _match_pattern(stem: str) -> re.Pattern[str]:
    return re.compile(r"(?:^|_)" + re.escape(stem) + r"(?:_|$)")


def test_body(test_path: str) -> str:
    """`tests/unit/scrapers/test_fotmob_parsers.py` -> `fotmob_parsers`."""
    basename = test_path.rsplit("/", 1)[-1]
    if basename.startswith("test_") and basename.endswith(".py"):
        return basename[len("test_") : -len(".py")]
    return basename


def select_tests(changed: list[str], available: list[str]):
    """Pure verdict over changed paths given the available test files.

    ("list", sorted_paths)                focused set (possibly empty)
    ("full", [(path, reason), ...])       escalation triggers, sorted by path
    """
    triggers: list[tuple[str, str]] = []
    selected: set[str] = set()
    for path in changed:
        norm = "/".join(_parts(path))
        kind, value = classify(path)
        if kind == "full":
            triggers.append((path, value))
        elif kind == "test":
            if value in available:
                selected.add(value)
        elif kind == "map_source_module":
            src, stem = value.split(":", 1)
            src_pattern = _match_pattern(src)
            src_tests = [t for t in available if src_pattern.search(test_body(t))]
            if src in SOURCE_WIDE_SCRAPERS:
                matches = src_tests
            else:
                eligible = (
                    src_tests
                    if src_tests
                    else [t for t in available if not _is_other_source_test(t, src)]
                )
                pattern = _match_pattern(stem)
                matches = [t for t in eligible if pattern.search(test_body(t))]
            if matches:
                selected.update(matches)
                for extra in MODULE_EXTRA_TESTS.get(norm, ()):
                    if extra in available:
                        selected.add(extra)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "map":
            pattern = _match_pattern(value)
            matches = [t for t in available if pattern.search(test_body(t))]
            if not matches:
                for src in sorted(SOURCE_WIDE_SCRAPERS):
                    if _match_pattern(src).search(value):
                        src_pattern = _match_pattern(src)
                        matches = [
                            t for t in available if src_pattern.search(test_body(t))
                        ]
                        break
            if matches:
                selected.update(matches)
                for extra in MODULE_EXTRA_TESTS.get(norm, ()):
                    if extra in available:
                        selected.add(extra)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "map_config":
            pattern = _match_pattern(value)
            matches = [t for t in available if pattern.search(test_body(t))]
            if matches:
                selected.update(matches)
                for extra in (
                    "tests/unit/configs/test_tournament_source_ids.py",
                    *CONFIG_EXTRA_TESTS.get(value, ()),
                ):
                    if extra in available:
                        selected.add(extra)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
    if triggers:
        return "full", sorted(triggers)
    return "list", sorted(selected)


def scan_available_tests(repo_root: Path) -> list[str]:
    """All tests/unit/**/test_*.py as sorted relative posix paths."""
    unit = repo_root / TESTS_UNIT
    if not unit.is_dir():
        return []
    return sorted(
        p.relative_to(repo_root).as_posix()
        for p in unit.rglob("test_*.py")
        if p.is_file()
    )


def _git(repo_root: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "--no-pager", *args],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or "git failed"
        raise RuntimeError(detail)
    return proc.stdout


def resolve_diff(
    repo_root: Path, base: str | None, head: str | None, worktree: bool
) -> tuple[list[str], str | None, str | None]:
    """Changed paths plus resolved base/head SHAs (None when not applicable)."""
    head_ref = head or "HEAD"
    if base is None:
        base = _git(repo_root, "merge-base", head_ref, "origin/master").strip()
        if not base:
            raise RuntimeError(f"no merge-base for {head_ref} and origin/master")
    if worktree:
        out = _git(repo_root, "diff", "--no-renames", "--name-only", base)
        head_sha = None
    else:
        out = _git(
            repo_root,
            "diff",
            "--no-renames",
            "--name-only",
            f"{base}...{head_ref}",
        )
        head_sha = _git(repo_root, "rev-parse", head_ref).strip() or None
    base_sha = _git(repo_root, "rev-parse", f"{base}^{{commit}}").strip() or None
    paths = [line for line in out.splitlines() if line.strip()]
    return paths, base_sha, head_sha


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Deterministic diff -> affected tests/unit selector (#2244)."
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--worktree", action="store_true")
    source.add_argument("--files", nargs="+", metavar="PATH")
    parser.add_argument("--base", metavar="REF")
    parser.add_argument("--head", metavar="REF")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--pytest-args", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    repo_root = REPO_ROOT
    try:
        if args.files is not None:
            changed = args.files
            base_sha = None
            head_sha = None
        else:
            changed, base_sha, head_sha = resolve_diff(
                repo_root, args.base, args.head, args.worktree
            )
        available = scan_available_tests(repo_root)
        verdict, payload = select_tests(changed, available)
    except RuntimeError as exc:  # git/diff failure
        print(f"select_tests_by_diff: {exc}", file=sys.stderr)
        return 3

    if args.json:
        print(
            json.dumps(
                {
                    "status": verdict,
                    "tests": payload if verdict == "list" else [],
                    "full_triggers": [
                        {"path": p, "reason": r} for p, r in (payload or [])
                    ]
                    if verdict == "full"
                    else [],
                    "base": base_sha,
                    "head": head_sha,
                },
                ensure_ascii=False,
            )
        )
        return 0

    if verdict == "full":
        if args.pytest_args:
            print(TESTS_UNIT)
        else:
            path, reason = payload[0]
            print(f"FULL {reason}: {path}")
        return 0

    for path in payload:
        print(path)
    if not payload:
        print(
            "select_tests_by_diff: no affected unit tests for this diff",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
