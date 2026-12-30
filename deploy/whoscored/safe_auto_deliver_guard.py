#!/usr/bin/env python3
"""Read-only Safe Auto-Deliver classifier for WhoScored (deploy/shared/auto_deliver_contract.md)."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

SOURCE_ID = "whoscored"

_SOURCE_TEST_RE = re.compile(r"^tests/.+whoscored.*\.py$")
_DANGEROUS_DIFF_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "version_or_schema_bump",
        re.compile(
            r"\b(?:"
            r"PARSER_VERSION|SCHEMA_VERSION|CATALOG_AND_STAGE_FEED_PARSER_VERSIONS|STAGE_XG_FEED_POLICY|"
            r"MATCH_AVAILABILITY_VERSION|RAW_MANIFEST_VERSION|RAW_RECEIPT_VERSION|FETCHER_VERSION|"
            r"STAGE_TEAM_FEED_CATALOG_VERSION|STATE_SCHEMA_VERSION|REPORT_SCHEMA_VERSION"
            r")\b"
        ),
    ),
    (
        "destructive_dml_or_ddl",
        re.compile(
            r"\b(?:DROP\s+TABLE|DELETE\s+FROM|TRUNCATE\s+TABLE|CREATE\s+TABLE|ALTER\s+TABLE|CREATE\s+OR\s+REPLACE\s+VIEW)\b",
            re.IGNORECASE,
        ),
    ),
)
_DAG_SCHEDULE_RE = re.compile(
    r"(?:\b(?:SCHEDULE|schedule|schedule_interval|max_active_runs|is_paused_upon_creation|pool|CHUNK_MATCH_LIMIT|MAX_WORKERS|ACTIVE_COOLDOWN|IDLE_COOLDOWN)\s*=|\bingest_scraper_pool\b)"
)
_SCHEMA_CONTRACT_RE = re.compile(
    r"(?:\b(?:NestedField|PartitionField|add_column)\s*\("
    r"|\b[A-Z0-9_]+_(?:SCHEMA|COLUMNS|CONTRACTS)\b(?:\s*:\s*[^=]+)?\s*="
    r"|[\"'][a-zA-Z0-9_]+[\"']\s*:\s*[\"'](?:VARCHAR|BIGINT|INTEGER|BOOLEAN|DOUBLE|DATE|TIMESTAMP(?:\(\d+\))?(?:\s+WITH\s+TIME\s+ZONE)?|VARBINARY|DECIMAL(?:\([^)]+\))?|ARRAY<[^>]+>|MAP<[^>]+>|ROW\([^)]+\))[\"'])"
)
_BUDGET_POLICY_PATHS = frozenset(
    {
        "scrapers/whoscored/runtime_limits.py",
        "scrapers/whoscored/trino_budget.py",
        "scrapers/whoscored/profile_policy.py",
    }
)
_SCHEMA_CONTRACT_PATHS = frozenset(
    {
        "scrapers/whoscored/repository.py",
        "scrapers/whoscored/trino.py",
    }
)
_LOCAL_SQLITE_STATE_PATHS = frozenset(
    {
        "scrapers/whoscored/history_state.py",
    }
)
_LOCAL_SQLITE_TABLE_RE = re.compile(
    r"\b(?:CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS|ALTER\s+TABLE|DELETE\s+FROM)\s+"
    r"(?:scopes|circuit|scope_rosters|proxy_health|proxy_cookies|runtime_kv)(?:\s|[\"'(),]|$)",
    re.IGNORECASE,
)
_FORBIDDEN_SQLITE_ALLOWLIST_RE = re.compile(
    r"(?:iceberg|bronze|silver|trino|whoscored_|pyiceberg|repository)",
    re.IGNORECASE,
)


def _line_is_destructive_dml_or_ddl(fpath: str, line: str, pattern: re.Pattern[str]) -> bool:
    if not pattern.search(line):
        return False
    if fpath in _LOCAL_SQLITE_STATE_PATHS:
        if (
            ";" not in line
            and _LOCAL_SQLITE_TABLE_RE.search(line)
            and not _FORBIDDEN_SQLITE_ALLOWLIST_RE.search(line)
            and not re.search(r"\b(?:DROP\s+TABLE|TRUNCATE\s+TABLE|CREATE\s+OR\s+REPLACE\s+VIEW)\b", line, re.IGNORECASE)
            and len(pattern.findall(line)) == 1
        ):
            return False
    return True


@dataclass(frozen=True)
class GuardDecision:
    """Structured Safe Auto-Deliver classification result."""

    verdict: str
    source: str
    prod_sha: str
    target_sha: str
    source_paths: list[str]
    owner_reasons: list[str]


def _is_whoscored_path(path: str) -> bool:
    norm = path.strip().lstrip("./")
    if not norm:
        return False
    if norm.startswith(("scrapers/whoscored/", "configs/whoscored/", "deploy/whoscored/")):
        return True
    if norm.startswith(("dags/", "dags/scripts/", "dags/plugins/")) and "whoscored" in Path(norm).name:
        return True
    return bool(_SOURCE_TEST_RE.match(norm))


def _is_shared_code_path(path: str) -> bool:
    norm = path.strip().lstrip("./")
    return (
        norm.startswith(
            (
                "scrapers/base/",
                "scrapers/utils/",
                "dags/utils/",
                "deploy/shared_writer/",
                "configs/medallion/",
            )
        )
        or norm == "scrapers/__init__.py"
    )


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
    """Classify changed paths and unified diff text for WhoScored Safe Auto-Deliver."""
    norm_paths = sorted({p.strip().lstrip("./") for p in changed_paths if p.strip()})
    source_paths = [p for p in norm_paths if _is_whoscored_path(p)]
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
        if p in _BUDGET_POLICY_PATHS:
            reasons.append(f"budget_or_rate_policy_change: {p}")
        elif p.startswith("deploy/whoscored/") and p != "deploy/whoscored/README.md":
            reasons.append(f"deploy_recipe_or_env_change: {p}")

    per_file_lines = _split_diff_by_file(diff_text)
    relevant_files = set(source_paths) | set(shared_paths)
    for fpath in sorted(relevant_files):
        if fpath.startswith("tests/") or fpath.endswith(".md"):
            continue
        changed_lines = per_file_lines.get(fpath, [])
        if not changed_lines:
            continue
        joined = "\n".join(changed_lines)
        for label, pattern in _DANGEROUS_DIFF_PATTERNS:
            if label == "destructive_dml_or_ddl":
                if any(
                    _line_is_destructive_dml_or_ddl(fpath, line, pattern)
                    for line in changed_lines
                ):
                    reasons.append(f"{label}: {fpath}")
            elif pattern.search(joined):
                reasons.append(f"{label}: {fpath}")
        if fpath.startswith("dags/") and _DAG_SCHEDULE_RE.search(joined):
            reasons.append(f"dag_schedule_or_pool_change: {fpath}")
        if fpath in _SCHEMA_CONTRACT_PATHS and _SCHEMA_CONTRACT_RE.search(joined):
            reasons.append(f"contract_schema_change: {fpath}")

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
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "--no-optional-locks", *args],
        capture_output=True,
        text=True,
    )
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
        description="Safe Auto-Deliver guard for WhoScored."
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
