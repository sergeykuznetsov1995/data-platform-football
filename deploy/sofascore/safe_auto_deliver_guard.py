#!/usr/bin/env python3
"""Read-only Safe Auto-Deliver classifier pilot for SofaScore."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

SOURCE_ID = "sofascore"

_SOURCE_TEST_RE = re.compile(r"^tests/.+sofascore.*\.py$")
_DANGEROUS_DIFF_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "version_or_schema_bump",
        re.compile(r"\b(?:PARSER_VERSION|SCHEMA_VERSION)\b"),
    ),
    (
        "dag_schedule_or_pool_change",
        re.compile(
            r"\b(?:schedule|schedule_interval|max_active_runs|max_active_tasks|"
            r"is_paused_upon_creation|sofascore_history_pool|sofascore_players_pool|"
            r"ingest_scraper_pool)\b"
        ),
    ),
    (
        "destructive_dml_or_ddl",
        re.compile(r"\b(?:DROP\s+TABLE|DELETE\s+FROM|TRUNCATE\s+TABLE|TRUNCATE)\b", re.IGNORECASE),
    ),
)
_MANIFEST_SCHEMA_RE = re.compile(
    r"\b(?:CREATE\s+TABLE|ALTER\s+TABLE)\b|\b(?:COLUMNS|SCHEMA)\s*=",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class GuardDecision:
    """Structured Safe Auto-Deliver classification result."""

    verdict: str
    source: str
    prod_sha: str
    target_sha: str
    source_paths: list[str]
    owner_reasons: list[str]


_OTHER_SOURCE_TOKENS = (
    "sofascore",
    "fbref",
    "fotmob",
    "transfermarkt",
    "whoscored",
    "espn",
    "clubelo",
    "understat",
    "capology",
    "sofifa",
    "matchhistory",
)


def _is_sofascore_path(path: str) -> bool:
    norm = path.strip().lstrip("./")
    if not norm:
        return False
    if norm.startswith(("scrapers/sofascore/", "configs/sofascore/", "deploy/sofascore/")):
        return True
    if norm == "scripts/proxy_filter/sofascore_registry.py":
        return True
    if norm.startswith(("dags/", "dags/scripts/", "dags/utils/", "scripts/")) and (
        "sofascore" in Path(norm).name
    ):
        return True
    return bool(_SOURCE_TEST_RE.match(norm))


def _is_shared_code_path(path: str) -> bool:
    norm = path.strip().lstrip("./")
    if norm.startswith(("scrapers/base/", "scrapers/utils/", "deploy/shared_writer/")):
        return True
    if norm == "scripts/proxy_filter/filter_proxy.py":
        return True
    if norm.startswith("dags/utils/") and norm.endswith(".py"):
        fname = Path(norm).name
        if not any(tok in fname for tok in _OTHER_SOURCE_TOKENS):
            return True
    return False


def _split_diff_by_file(diff_text: str) -> dict[str, list[str]]:
    per_file: dict[str, list[str]] = {}
    current_file: str | None = None
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            parts = line.split()
            if len(parts) >= 4:
                current_file = parts[3].removeprefix("b/")
                per_file.setdefault(current_file, [])
            else:
                current_file = None
            continue
        if current_file is None:
            continue
        if line.startswith(("+++", "---", "@@")):
            continue
        if line.startswith(("+", "-")):
            per_file[current_file].append(line[1:])
    return per_file


def classify_diff(
    changed_paths: list[str],
    diff_text: str = "",
    *,
    prod_sha: str = "",
    target_sha: str = "",
) -> GuardDecision:
    """Classify changed paths and unified diff text for SofaScore Safe Auto-Deliver."""
    norm_paths = sorted({p.strip().lstrip("./") for p in changed_paths if p.strip()})
    source_paths = [p for p in norm_paths if _is_sofascore_path(p)]
    shared_paths = [p for p in norm_paths if _is_shared_code_path(p)]

    if not source_paths and not shared_paths:
        return GuardDecision(
            verdict="NO_SOURCE_CHANGES",
            source=SOURCE_ID,
            prod_sha=prod_sha,
            target_sha=target_sha,
            source_paths=[],
            owner_reasons=[],
        )

    reasons: list[str] = []
    for p in shared_paths:
        reasons.append(f"shared_core_change: {p}")

    for p in source_paths:
        if p == "configs/sofascore/workload_policy.json":
            reasons.append(f"budget_or_rate_policy_change: {p}")
        elif p.startswith("deploy/sofascore/") and (
            p.endswith(".compose.yaml")
            or p in {
                "deploy/sofascore/sofascore.env.example",
                "deploy/sofascore/deploy.sh",
                "deploy/sofascore/auto_deliver.sh",
            }
        ):
            reasons.append(f"deploy_recipe_or_env_change: {p}")

    per_file_lines = _split_diff_by_file(diff_text)
    relevant_files = set(source_paths) | set(shared_paths)
    for fpath in sorted(relevant_files):
        changed_lines = per_file_lines.get(fpath, [])
        if not changed_lines:
            continue
        joined = "\n".join(changed_lines)
        for label, pattern in _DANGEROUS_DIFF_PATTERNS:
            if pattern.search(joined):
                reasons.append(f"{label}: {fpath}")
        if fpath == "scrapers/sofascore/manifest.py" and _MANIFEST_SCHEMA_RE.search(joined):
            reasons.append(f"manifest_schema_change: {fpath}")

    dedup_reasons = sorted(set(reasons))
    verdict = "NEEDS_OWNER" if dedup_reasons else "AUTO_SAFE"
    return GuardDecision(
        verdict=verdict,
        source=SOURCE_ID,
        prod_sha=prod_sha,
        target_sha=target_sha,
        source_paths=sorted(set(source_paths) | set(shared_paths)),
        owner_reasons=dedup_reasons,
    )


def _git(repo_root: Path, *args: str) -> str:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "--no-optional-locks", *args],
            capture_output=True,
            text=True,
            timeout=30,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"git command timed out after {exc.timeout}s") from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or "git command failed"
        raise RuntimeError(detail)
    return proc.stdout


def evaluate_repo(repo_root: Path, prod_sha: str, target_sha: str) -> GuardDecision:
    """Evaluate git diff `<prod_sha>..<target_sha>` in `repo_root`."""
    resolved_prod = _git(repo_root, "rev-parse", f"{prod_sha}^{{commit}}").strip()
    resolved_target = _git(repo_root, "rev-parse", f"{target_sha}^{{commit}}").strip()
    names_out = _git(
        repo_root, "diff", "--no-renames", "--name-only", f"{resolved_prod}..{resolved_target}"
    )
    changed_paths = [line for line in names_out.splitlines() if line.strip()]
    diff_out = _git(
        repo_root, "diff", "--no-renames", "--unified=0", f"{resolved_prod}..{resolved_target}"
    )
    return classify_diff(
        changed_paths,
        diff_out,
        prod_sha=resolved_prod,
        target_sha=resolved_target,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Safe Auto-Deliver guard pilot for SofaScore."
    )
    parser.add_argument("--repo", type=Path, required=True, help="Path to git repository")
    parser.add_argument("--prod-sha", required=True, help="Currently deployed production SHA")
    parser.add_argument("--target-sha", default="HEAD", help="Candidate SHA (default: HEAD)")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        decision = evaluate_repo(args.repo, args.prod_sha, args.target_sha)
    except RuntimeError as exc:
        print(f"safe_auto_deliver_guard: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(asdict(decision), ensure_ascii=False, indent=2))
    else:
        print(f"{decision.verdict} ({decision.source}: {decision.prod_sha[:8]}..{decision.target_sha[:8]})")
        for r in decision.owner_reasons:
            print(f"  - {r}")
    return 10 if decision.verdict == "NEEDS_OWNER" else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
