#!/usr/bin/env python3
"""Shared read-only Safe Auto-Deliver classifier (deploy/shared/auto_deliver_contract.md)."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

_VERSION_BUMP_RE = re.compile(
    r"\b(?:"
    r"PARSER_VERSION|SCHEMA_VERSION|"
    r"[A-Z0-9_]+_(?:PARSER_VERSION|SCHEMA_VERSION)|"
    r"RAW_MANIFEST_VERSION|RAW_RECEIPT_VERSION|FETCHER_VERSION|"
    r"STATE_SCHEMA_VERSION|REPORT_SCHEMA_VERSION"
    r")\b"
)
_DESTRUCTIVE_DML_DDL_RE = re.compile(
    r"\b(?:DROP\s+TABLE|DELETE\s+FROM|TRUNCATE\s+TABLE|CREATE\s+TABLE|ALTER\s+TABLE|CREATE\s+OR\s+REPLACE\s+VIEW)\b",
    re.IGNORECASE,
)
_DAG_SCHEDULE_RE = re.compile(
    r"(?:\b(?:SCHEDULE|schedule|schedule_interval|max_active_runs|max_active_tasks|"
    r"max_active_tis_per_dag|is_paused_upon_creation|pool|LIVE_POOL|HISTORY_POOL|"
    r"WAVE_HOURS|WAVE_MINUTE)\s*="
    r"|\b(?:ingest_scraper_pool|espn_live|espn_history|"
    r"transfermarkt_control|transfermarkt_proxy|"
    r"transfermarkt_backfill_proxy|transfermarkt_backfill_control)\b)"
)
_SCHEMA_CONTRACT_RE = re.compile(
    r"(?:\b(?:NestedField|PartitionField|add_column)\s*\("
    r"|\bpa\.schema\s*\("
    r"|\b[A-Z0-9_]+_(?:SCHEMA|COLUMNS|CONTRACTS)\b(?:\s*:\s*[^=]+)?\s*="
    r"|[\"'][a-zA-Z0-9_]+[\"']\s*:\s*[\"'](?:VARCHAR|BIGINT|INTEGER|BOOLEAN|DOUBLE|DATE|"
    r"TIMESTAMP(?:\(\d+\))?(?:\s+WITH\s+TIME\s+ZONE)?|VARBINARY|DECIMAL(?:\([^)]+\))?|"
    r"ARRAY<[^>]+>|MAP<[^>]+>|ROW\([^)]+\))[\"'])"
)
_ESPN_PROXY_LEAK_RE = re.compile(
    r"\b(?:HTTP_PROXY|HTTPS_PROXY|ALL_PROXY|SOCKS_PROXY|NO_PROXY|"
    r"PROXY_POOL[A-Z0-9_]*|PROXY_FILTER[A-Z0-9_]*|FLARESOLVERR[A-Z0-9_]*)\b",
    re.IGNORECASE,
)

_SHARED_PREFIXES = (
    "scrapers/base/",
    "scrapers/utils/",
    "dags/utils/",
    "deploy/shared_writer/",
    "deploy/shared/",
    "configs/medallion/",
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


@dataclass(frozen=True)
class SourceGuardSpec:
    """Per-source classification specification."""

    source_id: str
    is_source_path: Callable[[str], bool]
    is_dag_path: Callable[[str], bool]
    is_deploy_recipe_path: Callable[[str], bool]
    budget_policy_paths: frozenset[str] = frozenset()
    budget_policy_prefixes: tuple[str, ...] = ()
    schema_contract_paths: frozenset[str] = frozenset()
    extra_diff_patterns: tuple[tuple[str, re.Pattern[str]], ...] = ()


def _match_source_test(source: str, path: str) -> bool:
    return bool(re.match(rf"^tests/.*{re.escape(source)}.*$", path))


def _is_espn_path(path: str) -> bool:
    if path.startswith(("scrapers/espn/", "configs/espn/", "deploy/espn/")):
        return True
    if path.startswith("dags/") and "espn" in Path(path).name and path.endswith(".py"):
        return True
    return _match_source_test("espn", path) and path.endswith(".py")


def _is_espn_dag_path(path: str) -> bool:
    if path.startswith("deploy/espn/dags/") and path.endswith(".py"):
        return True
    return path.startswith("dags/") and "espn" in Path(path).name and path.endswith(".py")


def _is_espn_deploy_recipe_path(path: str) -> bool:
    if not path.startswith("deploy/espn/"):
        return False
    if path == "deploy/espn/README.md":
        return False
    if path.startswith("deploy/espn/systemd/"):
        return False
    if path.startswith("deploy/espn/dags/") and path.endswith(".py"):
        return False
    return True


def _is_generic_source_path(source: str, path: str) -> bool:
    if path.startswith((f"scrapers/{source}/", f"configs/{source}/", f"deploy/{source}/")):
        return True
    if re.match(rf"^scrapers/[^/]*{re.escape(source)}[^/]*$", path):
        return True
    if path.startswith("dags/") and source in Path(path).name and path.endswith(".py"):
        return True
    return _match_source_test(source, path)


def _is_generic_dag_path(source: str, path: str) -> bool:
    return path.startswith("dags/") and source in Path(path).name and path.endswith(".py")


def _is_generic_deploy_recipe_path(source: str, path: str) -> bool:
    return path.startswith(f"deploy/{source}/") and path != f"deploy/{source}/README.md"


SOURCE_SPECS: dict[str, SourceGuardSpec] = {
    "espn": SourceGuardSpec(
        source_id="espn",
        is_source_path=_is_espn_path,
        is_dag_path=_is_espn_dag_path,
        is_deploy_recipe_path=_is_espn_deploy_recipe_path,
        budget_policy_paths=frozenset(
            {
                "configs/espn/denominator.tsv",
                "configs/espn/history_scope.json",
                "configs/espn/transport_policy.json",
                "scrapers/espn/gate.py",
                "scrapers/espn/pace.py",
            }
        ),
        schema_contract_paths=frozenset(
            {
                "scrapers/espn/bronze_schema.py",
                "scrapers/espn/deep_schema.py",
                "scrapers/espn/parser_contracts.py",
                "scrapers/espn/bronze_writer.py",
            }
        ),
        extra_diff_patterns=(("proxy_leak", _ESPN_PROXY_LEAK_RE),),
    ),
    "clubelo": SourceGuardSpec(
        source_id="clubelo",
        is_source_path=lambda p: _is_generic_source_path("clubelo", p),
        is_dag_path=lambda p: _is_generic_dag_path("clubelo", p),
        is_deploy_recipe_path=lambda p: _is_generic_deploy_recipe_path("clubelo", p),
        budget_policy_paths=frozenset({"scrapers/clubelo/proxy_lease.py"}),
        budget_policy_prefixes=("configs/clubelo/",),
        schema_contract_paths=frozenset(
            {
                "scrapers/clubelo/iceberg_writer.py",
                "scrapers/clubelo/daily.py",
                "scrapers/clubelo/history.py",
            }
        ),
    ),
    "understat": SourceGuardSpec(
        source_id="understat",
        is_source_path=lambda p: _is_generic_source_path("understat", p),
        is_dag_path=lambda p: _is_generic_dag_path("understat", p),
        is_deploy_recipe_path=lambda p: _is_generic_deploy_recipe_path("understat", p),
        budget_policy_prefixes=("configs/understat/",),
        schema_contract_paths=frozenset(
            {
                "scrapers/understat/contracts.py",
                "scrapers/understat/manifest.py",
            }
        ),
    ),
    "fotmob": SourceGuardSpec(
        source_id="fotmob",
        is_source_path=lambda p: _is_generic_source_path("fotmob", p),
        is_dag_path=lambda p: _is_generic_dag_path("fotmob", p),
        is_deploy_recipe_path=lambda p: _is_generic_deploy_recipe_path("fotmob", p),
        budget_policy_paths=frozenset(
            {
                "scrapers/fotmob/shared_rate_limiter.py",
                "scrapers/fotmob/load_meter.py",
            }
        ),
        budget_policy_prefixes=("configs/fotmob/",),
        schema_contract_paths=frozenset(
            {
                "scrapers/fotmob/catalog_contract.py",
                "scrapers/fotmob/transfer_contract.py",
                "scrapers/fotmob/repository.py",
                "scrapers/fotmob/field_map.py",
            }
        ),
    ),
    "transfermarkt": SourceGuardSpec(
        source_id="transfermarkt",
        is_source_path=lambda p: _is_generic_source_path("transfermarkt", p),
        is_dag_path=lambda p: _is_generic_dag_path("transfermarkt", p),
        is_deploy_recipe_path=lambda p: _is_generic_deploy_recipe_path("transfermarkt", p),
        budget_policy_paths=frozenset(
            {
                "scrapers/transfermarkt/airflow_pools.py",
                "scrapers/transfermarkt/history_pool.py",
                "scrapers/transfermarkt/ops_traffic.py",
            }
        ),
        budget_policy_prefixes=("configs/transfermarkt/",),
        schema_contract_paths=frozenset(
            {
                "scrapers/transfermarkt/native_writer.py",
                "scrapers/transfermarkt/writer.py",
                "scrapers/transfermarkt/section_contracts.py",
                "scrapers/transfermarkt/models.py",
            }
        ),
    ),
}


def _is_shared_code_path(source_id: str, path: str) -> bool:
    norm = path.strip().lstrip("./")
    if norm == "scrapers/__init__.py":
        return True
    if norm.startswith("dags/utils/") and f"{source_id}_" in Path(norm).name:
        return False
    return norm.startswith(_SHARED_PREFIXES)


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


def _is_budget_policy_path(spec: SourceGuardSpec, path: str) -> bool:
    if path in spec.budget_policy_paths:
        return True
    if path.endswith("README.md"):
        return False
    return any(path.startswith(prefix) for prefix in spec.budget_policy_prefixes)


def classify_diff_for_source(
    source_id: str,
    changed_paths: list[str],
    diff_text: str = "",
    *,
    prod_sha: str = "",
    target_sha: str = "",
    include_shared: bool = True,
) -> GuardDecision:
    """Classify changed paths and unified diff text for a configured source."""
    if source_id not in SOURCE_SPECS:
        raise ValueError(f"unknown source_id: {source_id!r}")
    spec = SOURCE_SPECS[source_id]

    norm_paths = sorted({p.strip().lstrip("./") for p in changed_paths if p.strip()})
    source_paths = [p for p in norm_paths if spec.is_source_path(p)]
    shared_paths = (
        [p for p in norm_paths if _is_shared_code_path(source_id, p)] if include_shared else []
    )

    if not source_paths and not shared_paths:
        return GuardDecision(
            verdict="NO_SOURCE_CHANGES",
            source=source_id,
            prod_sha=prod_sha,
            target_sha=target_sha,
            source_paths=[],
            owner_reasons=[],
        )

    reasons: list[str] = []
    for p in shared_paths:
        reasons.append(f"shared_core_change: {p}")

    for p in source_paths:
        if _is_budget_policy_path(spec, p):
            reasons.append(f"budget_or_rate_policy_change: {p}")
        elif spec.is_deploy_recipe_path(p):
            reasons.append(f"deploy_recipe_or_env_change: {p}")

    per_file_lines = _split_diff_by_file(diff_text)
    relevant_files = set(source_paths) | set(shared_paths)
    for fpath in sorted(relevant_files):
        if fpath.startswith("tests/") or fpath.endswith(".md"):
            continue
        changed_lines = per_file_lines.get(fpath, [])
        if not changed_lines:
            continue
        non_comment_lines = [
            line for line in changed_lines if not line.lstrip().startswith("#")
        ]
        joined = "\n".join(changed_lines)
        joined_non_comment = "\n".join(non_comment_lines)

        if _VERSION_BUMP_RE.search(joined):
            reasons.append(f"version_or_schema_bump: {fpath}")
        if _DESTRUCTIVE_DML_DDL_RE.search(joined_non_comment):
            reasons.append(f"destructive_dml_or_ddl: {fpath}")
        if spec.is_dag_path(fpath) and _DAG_SCHEDULE_RE.search(joined_non_comment):
            reasons.append(f"dag_schedule_or_pool_change: {fpath}")
        if fpath in spec.schema_contract_paths and _SCHEMA_CONTRACT_RE.search(joined_non_comment):
            reasons.append(f"contract_schema_change: {fpath}")
        for label, pattern in spec.extra_diff_patterns:
            if pattern.search(joined_non_comment):
                reasons.append(f"{label}: {fpath}")

    dedup_reasons = sorted(set(reasons))
    verdict = "NEEDS_OWNER" if dedup_reasons else "AUTO_SAFE"
    return GuardDecision(
        verdict=verdict,
        source=source_id,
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


def evaluate_repo_for_source(
    source_id: str,
    repo_root: Path,
    prod_sha: str,
    target_sha: str,
    *,
    include_shared: bool = True,
) -> GuardDecision:
    """Evaluate git diff `<prod_sha>..<target_sha>` in `repo_root` for `source_id`."""
    if source_id not in SOURCE_SPECS:
        raise ValueError(f"unknown source_id: {source_id!r}")
    resolved_prod = _git(repo_root, "rev-parse", f"{prod_sha}^{{commit}}").strip()
    resolved_target = _git(repo_root, "rev-parse", f"{target_sha}^{{commit}}").strip()
    names_out = _git(
        repo_root, "diff", "--no-renames", "--name-only", f"{resolved_prod}..{resolved_target}"
    )
    changed_paths = [line for line in names_out.splitlines() if line.strip()]
    diff_out = _git(
        repo_root, "diff", "--no-renames", "--unified=0", f"{resolved_prod}..{resolved_target}"
    )
    return classify_diff_for_source(
        source_id,
        changed_paths,
        diff_out,
        prod_sha=resolved_prod,
        target_sha=resolved_target,
        include_shared=include_shared,
    )


def build_parser(source_id: str | None = None) -> argparse.ArgumentParser:
    description = (
        f"Safe Auto-Deliver guard for {source_id}."
        if source_id
        else "Shared Safe Auto-Deliver guard classifier."
    )
    parser = argparse.ArgumentParser(description=description)
    if source_id is None:
        parser.add_argument(
            "--source",
            required=True,
            choices=sorted(SOURCE_SPECS),
            help="Source identifier",
        )
    parser.add_argument("--repo", type=Path, required=True, help="Path to git repository")
    parser.add_argument("--prod-sha", required=True, help="Currently deployed production SHA")
    parser.add_argument("--target-sha", default="HEAD", help="Candidate SHA (default: HEAD)")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    parser.add_argument(
        "--source-only",
        action="store_true",
        help="Do not flag shared-core files outside the source (for source-only copiers)",
    )
    return parser


def run_cli(source_id: str | None = None, argv: list[str] | None = None) -> int:
    parser = build_parser(source_id)
    args = parser.parse_args(argv)
    resolved_source = source_id or args.source
    try:
        decision = evaluate_repo_for_source(
            resolved_source,
            args.repo,
            args.prod_sha,
            args.target_sha,
            include_shared=not args.source_only,
        )
    except (RuntimeError, ValueError) as exc:
        print(f"safe_auto_deliver_guard: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(asdict(decision), ensure_ascii=False, indent=2))
    else:
        print(
            f"{decision.verdict} ({decision.source}: "
            f"{decision.prod_sha[:8]}..{decision.target_sha[:8]})"
        )
        for reason in decision.owner_reasons:
            print(f"  - {reason}")
    return 10 if decision.verdict == "NEEDS_OWNER" else 0


if __name__ == "__main__":
    sys.exit(run_cli(None, sys.argv[1:]))
