#!/usr/bin/env python3
"""Select the unit tests affected by a diff (issue #2244).

Deterministic "diff -> affected test files" selector used by the focused-test
rule in AGENTS.md ("Проверка и сдача") and TESTING.md. Conservative by design:
any doubt escalates to a FULL verdict (run the whole local unit suite).

Mapping convention (basename stem search across all of tests/unit, augmented by
direct AST import and literal repo-path reference resolution when tests/unit is
present on disk, because test layout is cross-directory):

    scrapers/<src>/<module>.py             -> own/neutral test_*<module>*.py + AST importers
    scrapers/schemas/**                    -> FULL (shared Bronze data contracts)
    scripts/{proxy_filter,fbref_proxy}/**  -> FULL (shared paid-proxy gateway)
    scripts/flaresolverr_extended.py       -> FULL (shared browser solver gateway)
    dags/dag_<name>.py                     -> tests/unit/dags/test_dag_<name>.py + path refs
    dags/utils/<module>.py                 -> tests/unit/**/test_<module>*.py + AST importers
    dags/scripts/<x>.py                    -> tests/unit/**/test_<x>*.py + AST/path refs
    scripts/<x>.py                         -> tests/unit/**/test_<x>*.py + AST/path refs
    dags/sql/**/<x>.sql[.j2]               -> tests/unit/sql/test_<x>_*.py + path refs
    docs/**/*.sql[.j2]                     -> tests/unit/**/test_<x>*.py + path refs
    docs/**/*.{csv,json,yaml,yml,tsv}      -> referencing unit tests (or FULL if unmapped)
    .gitignore / *.md                      -> referencing unit tests when asserted on disk
    tests/fixtures/<src>/**                -> tests/unit/**/*<src>*.py
    configs/<src>/**                       -> tests/unit/**/*<src>*.py + tournament_source_ids
    deploy/<src>/**/*.{py,sh,patch,sql*}   -> tests/unit/**/*<src>*.py + AST/path refs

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
import ast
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
R_SCRAPER_SCHEMAS = "scraper-schemas"
R_SHARED_PROXY = "shared-proxy"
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
    "capology",
    "clubelo",
    "espn",
    "fbref",
    "fotmob",
    "matchhistory",
    "sofascore",
    "sofifa",
    "transfermarkt",
    "understat",
    "whoscored",
)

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

DOC_DATA_SUFFIXES: tuple[str, ...] = (".csv", ".json", ".yaml", ".yml", ".tsv")


def _source_prefix(name: str) -> str | None:
    for src in KNOWN_SOURCES:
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


def classify(path: str) -> tuple[str, str]:
    """Map one changed path to a verdict component.

    Returns one of:
        ("full", reason)              escalate to the full local suite
        ("test", path)                the changed path is itself a unit test file
        ("map", stem)                 search tests by basename stem
        ("map_scraper", "src:stem")   search own/neutral tests by stem + AST importers
        ("map_config", src)           map source-owned configs/<src>/** + consumers
        ("ref_only", norm)            must resolve at least one referencing test or FULL
        ("none", "")                  documentation/process change (plus optional disk refs)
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
    if under("scrapers") and "schemas" in parts[1:-1]:
        return "full", R_SCRAPER_SCHEMAS
    if norm == "scripts/flaresolverr_extended.py" or (
        under("scripts")
        and len(parts) >= 3
        and parts[1] in ("proxy_filter", "fbref_proxy")
    ):
        return "full", R_SHARED_PROXY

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
        return "full", R_FIXTURES
    if "fixtures" in parts:
        return "full", R_FIXTURES
    if len(parts) >= 3 and parts[0] == "configs":
        src = _source_prefix(parts[1])
        if src is not None:
            return "map_config", src
        return "full", R_CONFIGS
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
    if stem is not None and under("scrapers"):
        if len(stem) < 4:
            return "full", R_SHORT_STEM
        src = _source_prefix(parts[1]) if len(parts) >= 3 else None
        if src is not None:
            return "map_scraper", f"{src}:{stem}"
        return "map", stem

    if stem is not None and (under("dags") or under("scripts")):
        # dags/sql/** is covered by under("dags"); a stem shorter than 4
        # characters matches too broadly (e.g. "x", "abc") -> FULL.
        if len(stem) < 4:
            return "full", R_SHORT_STEM
        return "map", stem

    if under("docs"):
        if basename.endswith((".sql", ".sql.j2")) and stem is not None:
            if len(stem) < 4:
                return "full", R_SHORT_STEM
            return "map", stem
        if basename.endswith(DOC_DATA_SUFFIXES):
            return "ref_only", norm
        if basename.endswith(".md"):
            return "none", ""
        return "full", R_UNMAPPED_PATH

    if norm == ".gitignore":
        return "ref_only", norm

    if parts and parts[0] == ".github":
        if basename.endswith(".md"):
            return "none", ""
        return "full", R_UNMAPPED_PATH

    if basename.endswith(".md") or norm == "LICENSE":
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


_SOURCE_PATTERNS: dict[str, re.Pattern[str]] = {
    src: _match_pattern(src) for src in KNOWN_SOURCES
}


def test_body(test_path: str) -> str:
    """`tests/unit/scrapers/test_fotmob_parsers.py` -> `fotmob_parsers`."""
    basename = test_path.rsplit("/", 1)[-1]
    if basename.startswith("test_") and basename.endswith(".py"):
        return basename[len("test_") : -len(".py")]
    return basename


def _is_foreign_source_test(test_path: str, own_src: str) -> bool:
    """True if test_path's filename names another known source and NOT own_src."""
    body = test_body(test_path)
    if _SOURCE_PATTERNS[own_src].search(body):
        return False
    return any(
        pat.search(body)
        for other_src, pat in _SOURCE_PATTERNS.items()
        if other_src != own_src
    )


def _resolve_disk_references(
    repo_root: Path | None,
    changed_norms: list[str],
    available: list[str],
) -> dict[str, set[str]]:
    """Find unit tests in `available` that directly AST-import or reference each path.

    Fast two-stage scan: C-speed substring filter skips unrelated test files,
    then AST walk inspects imports and literal path constants on candidates.
    When `repo_root` is None or `tests/unit` does not exist on disk (e.g. pure
    synthetic unit tests), returns an empty mapping without touching disk.
    """
    if repo_root is None or not changed_norms or not available:
        return {}
    unit_dir = repo_root / TESTS_UNIT
    if not unit_dir.is_dir():
        return {}

    # Build target lookup keys for the changed paths only.
    module_targets: dict[str, set[str]] = {}  # dotted module -> {norm_path}
    path_parts_map: dict[str, list[str]] = {}
    filter_needles: set[str] = set()

    for norm in changed_norms:
        parts = _parts(norm)
        if not parts:
            continue
        path_parts_map[norm] = parts
        bname = parts[-1]
        filter_needles.add(bname)
        if norm.endswith(".py") and parts[0] in ("scrapers", "dags", "scripts", "deploy"):
            mod_full = norm[:-3].replace("/", ".")
            if mod_full.endswith(".__init__"):
                mod_full = mod_full[:-9]
            module_targets.setdefault(mod_full, set()).add(norm)
            leaf = mod_full.rsplit(".", 1)[-1]
            if leaf:
                filter_needles.add(leaf)
            if norm.startswith("dags/"):
                sub_mod = norm[len("dags/") : -3].replace("/", ".")
                if not sub_mod.endswith(".__init__"):
                    module_targets.setdefault(sub_mod, set()).add(norm)

    if not filter_needles:
        return {}

    refs: dict[str, set[str]] = {n: set() for n in changed_norms}
    needles_tuple = tuple(sorted(filter_needles))

    for t_rel in available:
        t_file = repo_root / t_rel
        if not t_file.is_file():
            continue
        try:
            src_text = t_file.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        if not any(nd in src_text for nd in needles_tuple):
            continue
        try:
            tree = ast.parse(src_text)
        except SyntaxError:
            continue

        segs: set[str] = set()
        slash_literals: list[str] = []
        bare_literals: set[str] = set()

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.name
                    while name:
                        for matched_norm in module_targets.get(name, ()):
                            refs[matched_norm].add(t_rel)
                        name = name.rsplit(".", 1)[0] if "." in name else ""
            elif isinstance(node, ast.ImportFrom) and node.module:
                base = node.module
                for alias in node.names:
                    cand = f"{base}.{alias.name}"
                    for matched_norm in module_targets.get(cand, ()):
                        refs[matched_norm].add(t_rel)
                name = base
                while name:
                    for matched_norm in module_targets.get(name, ()):
                        refs[matched_norm].add(t_rel)
                    name = name.rsplit(".", 1)[0] if "." in name else ""
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                val = node.value
                if not val or len(val) > 300 or "\n" in val:
                    continue
                if "/" in val:
                    slash_literals.append(val)
                    for part in val.split("/"):
                        if part and part != ".":
                            segs.add(part)
                else:
                    bare_literals.add(val)
                    segs.add(val)

        for norm, parts in path_parts_map.items():
            if t_rel in refs[norm]:
                continue
            bname = parts[-1]
            if len(parts) == 1:
                if bname in bare_literals or any(
                    lit == bname or lit == f"./{bname}" for lit in slash_literals
                ):
                    refs[norm].add(t_rel)
            else:
                if any(norm in lit for lit in slash_literals):
                    refs[norm].add(t_rel)
                elif bname in segs and all(p in segs for p in parts):
                    refs[norm].add(t_rel)

    return refs


def select_tests(
    changed: list[str],
    available: list[str],
    repo_root: Path | None = None,
):
    """Deterministic verdict over changed paths given the available test files.

    ("list", sorted_paths)                focused set (possibly empty)
    ("full", [(path, reason), ...])       escalation triggers, sorted by path
    """
    classified: list[tuple[str, str, str, str]] = []
    triggers: list[tuple[str, str]] = []
    non_full_norms: list[str] = []

    for path in changed:
        norm = "/".join(_parts(path))
        kind, value = classify(path)
        classified.append((path, norm, kind, value))
        if kind == "full":
            triggers.append((path, value))
        elif norm:
            non_full_norms.append(norm)

    if triggers:
        return "full", sorted(triggers)

    available_set = set(available)
    disk_refs = _resolve_disk_references(repo_root, non_full_norms, available)
    selected: set[str] = set()

    for path, norm, kind, value in classified:
        direct_refs = disk_refs.get(norm, set()) & available_set
        if kind == "test":
            if value in available_set:
                selected.add(value)
        elif kind == "map_scraper":
            own_src, stem = value.split(":", 1)
            pattern = _match_pattern(stem)
            matches = [
                t
                for t in available
                if pattern.search(test_body(t)) and not _is_foreign_source_test(t, own_src)
            ]
            combined = set(matches) | direct_refs
            if combined:
                selected.update(combined)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "map":
            pattern = _match_pattern(value)
            matches = [t for t in available if pattern.search(test_body(t))]
            combined = set(matches) | direct_refs
            if combined:
                selected.update(combined)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "map_config":
            pattern = _match_pattern(value)
            matches = [t for t in available if pattern.search(test_body(t))]
            combined = set(matches) | direct_refs
            if combined:
                selected.update(combined)
                for extra in (
                    "tests/unit/configs/test_tournament_source_ids.py",
                    *CONFIG_EXTRA_TESTS.get(value, ()),
                ):
                    if extra in available_set:
                        selected.add(extra)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "ref_only":
            if direct_refs:
                selected.update(direct_refs)
            else:
                triggers.append((path, R_NO_TEST_MAPPING))
        elif kind == "none":
            if direct_refs:
                selected.update(direct_refs)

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
        verdict, payload = select_tests(changed, available, repo_root=repo_root)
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
