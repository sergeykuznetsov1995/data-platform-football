#!/usr/bin/env python3
"""Unified Safe Auto-Deliver classifier and GitHub CI gate across platform contours.

Enforces `deploy/shared/auto_deliver_contract.md`:
1. Diff classification (`AUTO_SAFE`, `NO_SOURCE_CHANGES`, `OWNER_APPROVED` vs `NEEDS_OWNER`).
2. Fail-closed GitHub CI verification (`--check-ci` / `--only-ci`) on the exact 40-char commit SHA.
3. Optional atomic state persistence (`<state-dir>/<source>-needs-owner.json`) for `/status/`.

CLI exit codes:
    0  - Safe to proceed (`AUTO_SAFE`, `NO_SOURCE_CHANGES`, or `OWNER_APPROVED`, and `CI_GREEN` if checked)
    10 - `NEEDS_OWNER` (hold delivery until explicit owner approval)
    11 - `CI_PENDING` (GitHub CI check-runs still queued/in-progress on target SHA)
    12 - `CI_FAILED` (GitHub CI check-run or commit status failed on target SHA)
    2  - CLI argument, git, or GitHub API error (fail-closed)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from dataclasses import asdict, dataclass, field
from pathlib import Path

_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_GITHUB_SLUG_RE = re.compile(
    r"github\.com[:/](?P<owner>[A-Za-z0-9_.-]+)/(?P<repo>[A-Za-z0-9_.-]+?)(?:\.git)?/?$"
)
_MAX_CI_PAGES = 10

ALL_SOURCE_TOKENS: tuple[str, ...] = (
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


@dataclass(frozen=True)
class SourceProfile:
    """Per-source delivery boundary rules."""

    source_id: str
    whole_tree_contour: bool
    strict_contract_files: tuple[str, ...] = ()
    extra_source_files: tuple[str, ...] = ()
    extra_source_prefixes: tuple[str, ...] = ()
    policy_files: tuple[str, ...] = ()
    allowed_deploy_code_prefixes: tuple[str, ...] = ()
    # When set, scopes `shared_core_change` to only the shared paths actually deployed
    # by a contour that does not advance `accepted` on unrelated platform commits.
    deployed_shared_prefixes: tuple[str, ...] | None = None
    deployed_shared_files: tuple[str, ...] | None = None


SOURCE_PROFILES: dict[str, SourceProfile] = {
    "sofascore": SourceProfile(
        source_id="sofascore",
        whole_tree_contour=True,
        extra_source_files=("scripts/proxy_filter/sofascore_registry.py",),
        policy_files=(
            "configs/sofascore/workload_policy.json",
            "configs/sofascore/all_mens_campaign.json",
        ),
    ),
    "transfermarkt": SourceProfile(
        source_id="transfermarkt",
        whole_tree_contour=True,
        strict_contract_files=("scrapers/transfermarkt/section_contracts.py",),
        policy_files=(
            "configs/transfermarkt/workload_policy.json",
            "dags/configs/transfermarkt/standing_approval_policy.json",
            "dags/configs/transfermarkt/standing_backfill_policy.json",
            "dags/configs/transfermarkt/standing_registry_policy.json",
            "dags/configs/transfermarkt/achievements_standing_approval_policy.json",
        ),
    ),
    "fotmob": SourceProfile(
        source_id="fotmob",
        whole_tree_contour=True,
        strict_contract_files=(
            "scrapers/fotmob/catalog_contract.py",
            "scrapers/fotmob/transfer_contract.py",
        ),
        policy_files=("configs/fotmob/workload_policy.json",),
    ),
    # ESPN archives only `ARCHIVE_PATHS = ("deploy/espn", "scrapers", "configs/espn")`
    # and skips unrelated commits without advancing `state/accepted`.
    "espn": SourceProfile(
        source_id="espn",
        whole_tree_contour=True,
        strict_contract_files=(
            "scrapers/espn/parser_contracts.py",
            "scrapers/espn/transport_contracts.py",
            "scrapers/espn/bronze_schema.py",
            "scrapers/espn/deep_schema.py",
        ),
        policy_files=(
            "configs/espn/workload_policy.json",
            "configs/espn/transport_policy.json",
        ),
        allowed_deploy_code_prefixes=("deploy/espn/dags/", "deploy/espn/systemd/"),
        deployed_shared_prefixes=(
            "scrapers/base/",
            "scrapers/schemas/",
            "scrapers/sources/",
            "scrapers/utils/",
        ),
        deployed_shared_files=("scrapers/__init__.py",),
    ),
    # WhoScored filters on `WS_PATHS` and skips unrelated commits without advancing `whoscored-accepted`.
    "whoscored": SourceProfile(
        source_id="whoscored",
        whole_tree_contour=True,
        strict_contract_files=(
            "scrapers/whoscored/runtime_contract.py",
            "scrapers/whoscored/runtime_contract.lock",
            "scrapers/schemas/whoscored.py",
        ),
        policy_files=(
            "configs/whoscored/workload_policy.json",
            "scrapers/whoscored/profile_policy.py",
        ),
        deployed_shared_prefixes=(
            "scrapers/base/",
            "scrapers/schemas/",
            "scrapers/utils/",
            "configs/medallion/",
            "dags/utils/",
        ),
        deployed_shared_files=("scrapers/__init__.py",),
    ),
    "fbref": SourceProfile(
        source_id="fbref",
        whole_tree_contour=True,
        strict_contract_files=(
            "scrapers/fbref/typed_bronze.py",
            "scrapers/schemas/fbref.py",
        ),
        extra_source_prefixes=("scripts/fbref_proxy/",),
        policy_files=(
            "configs/fbref/workload_policy.json",
            "scrapers/fbref/policy.py",
        ),
    ),
    # ClubElo and Understat perform source-only file overlays into the shared tree
    # without writing shared core files (compatibility is checked separately against live tree).
    "clubelo": SourceProfile(
        source_id="clubelo",
        whole_tree_contour=False,
        policy_files=("configs/clubelo/workload_policy.json",),
    ),
    "understat": SourceProfile(
        source_id="understat",
        whole_tree_contour=False,
        strict_contract_files=("scrapers/understat/contracts.py",),
        policy_files=("configs/understat/workload_policy.json",),
    ),
}

KNOWN_SOURCES: tuple[str, ...] = tuple(sorted(SOURCE_PROFILES))

_DANGEROUS_DIFF_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "version_or_schema_bump",
        re.compile(r"\b(?:PARSER_VERSION|SCHEMA_VERSION|MATCH_AVAILABILITY_VERSION)\b"),
    ),
    (
        "dag_schedule_or_pool_change",
        re.compile(
            r"\b(?:schedule|schedule_interval|max_active_runs|max_active_tasks|"
            r"max_active_tis_per_dag|is_paused_upon_creation|pool_slots|"
            r"[a-z0-9_]+_pool)\b"
            r"|\b(?:(?:[A-Z0-9_]+_)?(?:SCHEDULE|SCHEDULE_INTERVAL|POOL|POOL_SLOTS|"
            r"MAX_ACTIVE_RUNS|MAX_ACTIVE_TASKS|MAX_ACTIVE_TIS_PER_DAG))\s*="
            r"|\bpool\s*="
        ),
    ),
    (
        "destructive_dml_or_ddl",
        re.compile(
            r"\b(?:CREATE\s+TABLE|ALTER\s+TABLE|DROP\s+TABLE|DELETE\s+FROM|"
            r"TRUNCATE\s+TABLE|TRUNCATE|MERGE\s+INTO)\b",
            re.IGNORECASE,
        ),
    ),
)

_MANIFEST_SCHEMA_RE = re.compile(
    r"\b(?:CREATE\s+TABLE|ALTER\s+TABLE)\b"
    r"|\b(?:COLUMNS|SCHEMA|TABLE_SCHEMAS|GENERIC_TABLE_SCHEMAS|BRONZE_TABLES|"
    r"[A-Z][A-Z0-9_]*(?:_SCHEMA|_COLUMNS|_TABLES))\s*="
    r"|\b(?:RAW_TABLE|POINT_TABLE|MATCH_TABLE|MANIFEST_TABLE)\s*="
    r"|\bpa\.(?:field|schema|int\d+|uint\d+|float\d+|string|large_string|bool_|timestamp|date\d+|list_|struct|decimal\d*)\s*\("
    r"|\b(?:\w*TableContract|ColumnSpec)\s*\(",
)

_POLICY_FILENAME_RE = re.compile(
    r"(?:workload_policy|transport_policy|policy|budget|rate_limit|campaign).*\.(?:json|ya?ml|py)$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class CIDecision:
    """Structured GitHub CI verification result for a single commit SHA."""

    verdict: str  # CI_GREEN | CI_PENDING | CI_FAILED | CI_ERROR | NOT_CHECKED
    repo_slug: str
    target_sha: str
    required_checks: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class GuardDecision:
    """Structured Safe Auto-Deliver classification and CI result."""

    verdict: str  # AUTO_SAFE | NO_SOURCE_CHANGES | OWNER_APPROVED | NEEDS_OWNER
    source: str
    prod_sha: str
    target_sha: str
    source_paths: list[str]
    owner_reasons: list[str]
    ci_verdict: str = "NOT_CHECKED"
    ci_reasons: list[str] = field(default_factory=list)


def _norm_path(path: str) -> str:
    return path.strip().lstrip("./")


def _is_source_path(profile: SourceProfile, path: str) -> bool:
    norm = _norm_path(path)
    if not norm:
        return False
    src = profile.source_id
    if (
        norm in profile.extra_source_files
        or norm in profile.strict_contract_files
        or norm in profile.policy_files
    ):
        return True
    if profile.extra_source_prefixes and norm.startswith(profile.extra_source_prefixes):
        return True
    if norm.startswith(
        (
            f"scrapers/{src}/",
            f"configs/{src}/",
            f"dags/configs/{src}/",
            f"deploy/{src}/",
        )
    ):
        return True
    if norm.startswith(("dags/", "dags/scripts/", "dags/utils/", "scripts/", "transform/")) and (
        src in Path(norm).name.lower() or f"/{src}/" in f"/{norm.lower()}"
    ):
        return True
    if norm.startswith("tests/") and norm.endswith(".py") and src in norm.lower():
        return True
    return False


def _is_shared_code_path(path: str, profile: SourceProfile | None = None) -> bool:
    norm = _norm_path(path)
    if not norm:
        return False
    is_shared = False
    if norm.startswith(
        (
            "scrapers/base/",
            "scrapers/schemas/",
            "scrapers/sources/",
            "scrapers/utils/",
            "deploy/shared/",
            "deploy/shared_writer/",
            "deploy/shared_dependencies/",
            "configs/medallion/",
            "configs/proxy_filter/",
            "configs/trino/",
            "docker/",
        )
    ):
        # Source-specific schema files (e.g. scrapers/schemas/fbref.py) only affect their source or whole-tree shared builds.
        if norm.startswith("scrapers/schemas/"):
            stem = Path(norm).stem.lower()
            if profile is not None and any(tok == stem for tok in ALL_SOURCE_TOKENS if tok != profile.source_id):
                is_shared = False
            else:
                is_shared = True
        else:
            is_shared = True
    elif norm in {
        "scrapers/__init__.py",
        "scripts/flaresolverr_extended.py",
        "dags/.airflowignore",
        "compose.yaml",
        ".env.example",
        "pyproject.toml",
        "requirements.txt",
        "requirements-ci.txt",
    }:
        is_shared = True
    elif norm.startswith(("dags/utils/", "scripts/proxy_filter/")) and norm.endswith(".py"):
        fname = Path(norm).name.lower()
        if not any(tok in fname for tok in ALL_SOURCE_TOKENS):
            is_shared = True

    if not is_shared:
        return False
    if profile is not None and (
        profile.deployed_shared_prefixes is not None or profile.deployed_shared_files is not None
    ):
        allowed_prefixes = profile.deployed_shared_prefixes or ()
        allowed_files = set(profile.deployed_shared_files or ())
        if norm not in allowed_files and not norm.startswith(allowed_prefixes):
            return False
    return True


def _is_silver_or_gold_transform_path(path: str) -> bool:
    norm = _norm_path(path)
    if norm.startswith(("dags/dag_transform_", "dags/sql/", "transform/")):
        return True
    if norm.startswith("dags/utils/") and norm.endswith(".py"):
        lower_name = Path(norm).name.lower()
        if "silver" in lower_name or "gold" in lower_name:
            return True
    return False


def _is_deploy_recipe_change(profile: SourceProfile, path: str) -> bool:
    norm = _norm_path(path)
    src = profile.source_id
    prefix = f"deploy/{src}/"
    if not norm.startswith(prefix):
        return False
    if norm.endswith(".md"):
        return False
    for allowed in profile.allowed_deploy_code_prefixes:
        if norm.startswith(allowed) and (allowed.endswith("/systemd/") or norm.endswith(".py")):
            return False
    return True


def _is_policy_change(profile: SourceProfile, path: str) -> bool:
    norm = _norm_path(path)
    if norm in profile.policy_files:
        return True
    src = profile.source_id
    if norm.startswith((f"configs/{src}/", f"dags/configs/{src}/")) and _POLICY_FILENAME_RE.search(
        Path(norm).name
    ):
        return True
    if norm.startswith("scripts/fbref_proxy/"):
        return True
    return False


def _unquote_git_c_path(token: str) -> str:
    """Decode a Git C-quoted path token if surrounded by double quotes."""
    tok = token.strip()
    if len(tok) < 2 or tok[0] != '"' or tok[-1] != '"':
        return tok
    inner = tok[1:-1]
    out = bytearray()
    i = 0
    n = len(inner)
    escapes = {"a": 0x07, "b": 0x08, "t": 0x09, "n": 0x0A, "v": 0x0B, "f": 0x0C, "r": 0x0D, '"': 0x22, "\\": 0x5C}
    while i < n:
        ch = inner[i]
        if ch != "\\" or i + 1 >= n:
            out.extend(ch.encode("utf-8"))
            i += 1
            continue
        nxt = inner[i + 1]
        if nxt in escapes:
            out.append(escapes[nxt])
            i += 2
        elif nxt in "01234567":
            oct_digits = nxt
            j = i + 2
            while j < n and len(oct_digits) < 3 and inner[j] in "01234567":
                oct_digits += inner[j]
                j += 1
            out.append(int(oct_digits, 8) & 0xFF)
            i = j
        else:
            out.extend(nxt.encode("utf-8"))
            i += 2
    return out.decode("utf-8", errors="replace")


def _parse_diff_header_target(header_line: str) -> str | None:
    """Extract target repo-relative path from `diff --git a/<p> b/<p>` (supporting spaces & C-quoting)."""
    body = header_line[len("diff --git ") :].strip()
    # 1. Exact `--no-renames` unquoted symmetry: `a/<p> b/<p>` has identical left and right `<p>`,
    #    even when `<p>` itself contains arbitrary spaces (or even `" b/"` inside `<p>`!).
    if body.startswith("a/") and len(body) >= 5 and (len(body) - 5) % 2 == 0:
        path_len = (len(body) - 5) // 2
        left_p = body[2 : 2 + path_len]
        sep = body[2 + path_len : 5 + path_len]
        right_p = body[5 + path_len :]
        if sep == " b/" and left_p == right_p:
            return right_p

    # 2. Quoted or mixed `diff --git "a/..." "b/..."` header
    match = re.match(r'^(?:"((?:[^"\\]|\\.)+)"|a/(.+?))\s+(?:"((?:[^"\\]|\\.)+)"|b/(.+))$', body)
    if match:
        b_quoted, b_plain = match.group(3), match.group(4)
        if b_quoted is not None:
            unq = _unquote_git_c_path(f'"{b_quoted}"')
            return unq[2:] if unq.startswith("b/") else unq
        if b_plain is not None:
            return b_plain
    return None


def _parse_plus_minus_file_header(line: str) -> str | None:
    """Extract repo-relative path from `+++ b/<p>` or `--- a/<p>` metadata lines."""
    raw = line[4:].strip()
    if raw == "/dev/null":
        return None
    unq = _unquote_git_c_path(raw)
    if unq.startswith(("a/", "b/")):
        return unq[2:]
    return unq


def _split_diff_by_file(diff_text: str) -> dict[str, list[str]]:
    """Extract added and removed content lines per file without dropping `--`/`++` lines inside hunks."""
    per_file: dict[str, list[str]] = {}
    current_file: str | None = None
    in_hunk = False
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            current_file = _parse_diff_header_target(line)
            in_hunk = False
            if current_file is not None:
                per_file.setdefault(current_file, [])
            continue
        if line.startswith("@@"):
            in_hunk = True
            if current_file is not None:
                per_file.setdefault(current_file, [])
            continue
        if not in_hunk:
            if line.startswith("+++ "):
                parsed = _parse_plus_minus_file_header(line)
                if parsed is not None:
                    current_file = parsed
                    per_file.setdefault(current_file, [])
            elif line.startswith("--- ") and current_file is None:
                parsed = _parse_plus_minus_file_header(line)
                if parsed is not None:
                    current_file = parsed
                    per_file.setdefault(current_file, [])
            continue
        if current_file is None or line.startswith("\\ No newline at end of file"):
            continue
        if line.startswith(("+", "-")):
            per_file[current_file].append(line[1:])
    return per_file


def classify_diff(
    changed_paths: list[str],
    diff_text: str = "",
    *,
    source: str = "sofascore",
    prod_sha: str = "",
    target_sha: str = "",
) -> GuardDecision:
    """Classify changed paths and unified diff text for `source` per Safe Auto-Deliver contract."""
    if source not in SOURCE_PROFILES:
        raise ValueError(f"Unsupported source {source!r}; expected one of {KNOWN_SOURCES}")
    profile = SOURCE_PROFILES[source]

    norm_paths = sorted(
        {
            _norm_path(_unquote_git_c_path(p))
            for p in changed_paths
            if _norm_path(_unquote_git_c_path(p))
        }
    )
    source_paths = [p for p in norm_paths if _is_source_path(profile, p)]
    shared_paths = (
        [p for p in norm_paths if _is_shared_code_path(p, profile) and p not in source_paths]
        if profile.whole_tree_contour
        else []
    )

    if not source_paths and not shared_paths:
        return GuardDecision(
            verdict="NO_SOURCE_CHANGES",
            source=source,
            prod_sha=prod_sha,
            target_sha=target_sha,
            source_paths=[],
            owner_reasons=[],
        )

    reasons: list[str] = []
    for p in shared_paths:
        if p == "deploy/shared/auto_deliver_contract.md":
            continue
        reasons.append(f"shared_core_change: {p}")

    for p in source_paths:
        if _is_policy_change(profile, p):
            reasons.append(f"budget_or_rate_policy_change: {p}")
        elif _is_deploy_recipe_change(profile, p):
            reasons.append(f"deploy_recipe_or_env_change: {p}")
        elif _is_silver_or_gold_transform_path(p):
            reasons.append(f"silver_or_transform_change: {p}")
        if p in profile.strict_contract_files:
            reasons.append(f"schema_or_contract_change: {p}")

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
            if pattern.search(joined):
                reasons.append(f"{label}: {fpath}")
        if fpath.endswith(".py") and _MANIFEST_SCHEMA_RE.search(joined):
            reasons.append(f"manifest_schema_change: {fpath}")

    dedup_reasons = sorted(set(reasons))
    verdict = "NEEDS_OWNER" if dedup_reasons else "AUTO_SAFE"
    return GuardDecision(
        verdict=verdict,
        source=source,
        prod_sha=prod_sha,
        target_sha=target_sha,
        source_paths=sorted(set(source_paths) | set(shared_paths)),
        owner_reasons=dedup_reasons,
    )


def _git(repo_root: Path, *args: str, timeout: float = 30.0) -> str:
    safe_dirs: list[str] = []
    for candidate in (str(repo_root), str(repo_root.resolve())):
        if candidate not in safe_dirs:
            safe_dirs.append(candidate)
    cmd = ["git", "-c", "core.quotepath=false"]
    for sd in safe_dirs:
        cmd.extend(["-c", f"safe.directory={sd}"])
    cmd.extend(["-C", str(repo_root), "--no-optional-locks", *args])
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"git command timed out after {timeout}s") from exc
    except OSError as exc:
        raise RuntimeError(f"git execution failed: {exc}") from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or "git command failed"
        raise RuntimeError(detail)
    return proc.stdout


def evaluate_repo(
    repo_root: Path,
    prod_sha: str,
    target_sha: str,
    *,
    source: str = "sofascore",
) -> GuardDecision:
    """Evaluate git diff `<prod_sha>..<target_sha>` in `repo_root`."""
    resolved_prod = _git(repo_root, "rev-parse", f"{prod_sha}^{{commit}}").strip()
    resolved_target = _git(repo_root, "rev-parse", f"{target_sha}^{{commit}}").strip()
    names_out = _git(
        repo_root,
        "diff",
        "--no-renames",
        "-z",
        "--name-only",
        f"{resolved_prod}..{resolved_target}",
    )
    changed_paths = [entry for entry in names_out.split("\0") if entry.strip()]
    diff_out = _git(
        repo_root,
        "diff",
        "--no-renames",
        "--unified=0",
        f"{resolved_prod}..{resolved_target}",
    )
    return classify_diff(
        changed_paths,
        diff_out,
        source=source,
        prod_sha=resolved_prod,
        target_sha=resolved_target,
    )


def _parse_github_slug(remote_url: str) -> str | None:
    match = _GITHUB_SLUG_RE.search(remote_url.strip())
    if not match:
        return None
    return f"{match.group('owner')}/{match.group('repo')}"


def resolve_github_repo_slug(repo_root: Path | None, explicit_slug: str | None = None) -> str:
    """Resolve `owner/repo` from explicit flag/env or git `origin` remote (following local clone upstream)."""
    raw = (explicit_slug or os.environ.get("AUTO_DELIVER_GITHUB_REPO") or "").strip()
    if raw:
        if re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", raw):
            return raw
        parsed = _parse_github_slug(raw)
        if parsed:
            return parsed
        raise RuntimeError(f"invalid GitHub repository slug: {raw!r}")

    if repo_root is None:
        raise RuntimeError("cannot resolve GitHub repository slug without --repo or --github-repo")

    visited: set[Path] = set()
    cur: Path | None = repo_root
    for _ in range(3):
        if cur is None:
            break
        real_cur = cur.resolve()
        if real_cur in visited or not real_cur.exists():
            break
        visited.add(real_cur)
        try:
            origin_url = _git(real_cur, "remote", "get-url", "origin", timeout=10.0).strip()
        except RuntimeError:
            break
        slug = _parse_github_slug(origin_url)
        if slug:
            return slug
        candidate_path = origin_url[len("file://") :] if origin_url.startswith("file://") else origin_url
        cand = Path(candidate_path)
        if not cand.is_absolute():
            cand = (real_cur / cand).resolve()
        cur = cand if cand.exists() else None

    raise RuntimeError(
        f"cannot determine GitHub owner/repo from git remote 'origin' of {repo_root}; "
        "set --github-repo or AUTO_DELIVER_GITHUB_REPO"
    )


def _gh_api_raw(gh_bin: str, endpoint: str, *, timeout: float = 30.0) -> object:
    try:
        proc = subprocess.run(
            [gh_bin, "api", endpoint],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"gh api timed out after {timeout}s on {endpoint}") from exc
    except OSError as exc:
        raise RuntimeError(f"gh execution failed ({gh_bin}): {exc}") from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"gh api exited {proc.returncode}"
        raise RuntimeError(f"gh api failed on {endpoint}: {detail}")
    try:
        return json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError(f"gh api returned invalid JSON on {endpoint}") from exc


def _gh_api_json(gh_bin: str, endpoint: str, *, timeout: float = 30.0) -> dict[str, object]:
    payload = _gh_api_raw(gh_bin, endpoint, timeout=timeout)
    if not isinstance(payload, dict):
        raise RuntimeError(f"gh api returned non-object JSON on {endpoint}")
    return payload


def _fetch_all_check_runs(
    gh_bin: str,
    repo_slug: str,
    sha: str,
    *,
    timeout: float = 30.0,
) -> list[object]:
    first_endpoint = f"repos/{repo_slug}/commits/{sha}/check-runs?per_page=100"
    first_payload = _gh_api_json(gh_bin, first_endpoint, timeout=timeout)
    raw_runs = first_payload.get("check_runs")
    if not isinstance(raw_runs, list):
        raise RuntimeError("malformed check-runs payload: missing check_runs list")
    total_raw = first_payload.get("total_count", len(raw_runs))
    if isinstance(total_raw, bool) or not isinstance(total_raw, int) or total_raw < 0:
        raise RuntimeError("malformed check-runs payload: invalid total_count")
    all_runs = list(raw_runs)
    page = 2
    while len(all_runs) < total_raw:
        if page > _MAX_CI_PAGES:
            raise RuntimeError(
                f"check-runs count ({total_raw}) exceeds pagination safety cap ({_MAX_CI_PAGES * 100})"
            )
        page_payload = _gh_api_json(
            gh_bin,
            f"repos/{repo_slug}/commits/{sha}/check-runs?per_page=100&page={page}",
            timeout=timeout,
        )
        page_runs = page_payload.get("check_runs")
        if not isinstance(page_runs, list) or not page_runs:
            raise RuntimeError(
                f"truncated check-runs pagination at page {page} ({len(all_runs)}/{total_raw})"
            )
        all_runs.extend(page_runs)
        page += 1
    return all_runs


def _fetch_all_commit_statuses(
    gh_bin: str,
    repo_slug: str,
    sha: str,
    *,
    timeout: float = 30.0,
) -> list[object]:
    status_endpoint = f"repos/{repo_slug}/commits/{sha}/status?per_page=100"
    status_payload = _gh_api_json(gh_bin, status_endpoint, timeout=timeout)
    raw_statuses = status_payload.get("statuses")
    if not isinstance(raw_statuses, list):
        raise RuntimeError("malformed commit status payload: missing statuses list")
    total_raw = status_payload.get("total_count", len(raw_statuses))
    if isinstance(total_raw, bool) or not isinstance(total_raw, int) or total_raw < 0:
        raise RuntimeError("malformed commit status payload: invalid total_count")
    all_statuses = list(raw_statuses)
    page = 2
    while len(all_statuses) < total_raw:
        if page > _MAX_CI_PAGES:
            raise RuntimeError(
                f"commit statuses count ({total_raw}) exceeds pagination safety cap ({_MAX_CI_PAGES * 100})"
            )
        page_payload = _gh_api_json(
            gh_bin,
            f"repos/{repo_slug}/commits/{sha}/status?per_page=100&page={page}",
            timeout=timeout,
        )
        page_statuses = page_payload.get("statuses")
        if not isinstance(page_statuses, list) or not page_statuses:
            raise RuntimeError(
                f"truncated commit status pagination at page {page} ({len(all_statuses)}/{total_raw})"
            )
        all_statuses.extend(page_statuses)
        page += 1
    return all_statuses


def verify_commit_ci(
    repo_slug: str,
    commit_sha: str,
    *,
    gh_bin: str = "gh",
    required_checks: tuple[str, ...] = ("unit-suite",),
    timeout: float = 30.0,
) -> CIDecision:
    """Fail-closed GitHub Check Runs + Commit Status verifier on exact 40-char `commit_sha`."""
    sha = commit_sha.strip().lower()
    if not _SHA40_RE.match(sha):
        return CIDecision(
            verdict="CI_ERROR",
            repo_slug=repo_slug,
            target_sha=commit_sha,
            required_checks=list(required_checks),
            reasons=[f"target_sha is not a 40-char hex commit SHA: {commit_sha!r}"],
        )

    try:
        raw_runs = _fetch_all_check_runs(gh_bin, repo_slug, sha, timeout=timeout)
        raw_statuses = _fetch_all_commit_statuses(gh_bin, repo_slug, sha, timeout=timeout)
    except RuntimeError as exc:
        return CIDecision(
            verdict="CI_ERROR",
            repo_slug=repo_slug,
            target_sha=sha,
            required_checks=list(required_checks),
            reasons=[str(exc)],
        )

    # Deduplicate reruns on the same commit SHA by keeping the highest check-run id per check name.
    latest_by_name: dict[str, dict[str, object]] = {}
    for idx, item in enumerate(raw_runs):
        if not isinstance(item, dict):
            return CIDecision(
                verdict="CI_ERROR",
                repo_slug=repo_slug,
                target_sha=sha,
                required_checks=list(required_checks),
                reasons=["malformed check-runs payload: non-object check_run entry"],
            )
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        run_id_raw = item.get("id")
        run_id = int(run_id_raw) if isinstance(run_id_raw, int) and not isinstance(run_id_raw, bool) else idx
        prev = latest_by_name.get(name)
        prev_id = int(prev.get("_rank_id", -1)) if prev is not None else -1
        if prev is None or run_id >= prev_id:
            copied = dict(item)
            copied["_rank_id"] = run_id
            latest_by_name[name] = copied

    failed: list[str] = []
    pending: list[str] = []
    req_set = set(required_checks)

    for req in required_checks:
        run = latest_by_name.get(req)
        if run is None:
            pending.append(f"missing_required_check: {req}")
            continue
        st = str(run.get("status") or "").lower()
        concl = str(run.get("conclusion") or "").lower()
        if st != "completed":
            pending.append(f"required_check_pending: {req} (status={st or 'unknown'})")
        elif concl != "success":
            failed.append(f"required_check_failed: {req} (conclusion={concl or 'none'})")

    for name, run in sorted(latest_by_name.items()):
        if name in req_set:
            continue
        st = str(run.get("status") or "").lower()
        concl = str(run.get("conclusion") or "").lower()
        if st != "completed":
            # Scheduled nightly run on master should not block daytime delivery while running,
            # unless it already finished red on this exact SHA.
            if name == "nightly-unit-suite":
                continue
            pending.append(f"check_pending: {name} (status={st or 'unknown'})")
        elif concl not in ("success", "neutral", "skipped"):
            failed.append(f"check_failed: {name} (conclusion={concl or 'none'})")

    if raw_statuses:
        latest_status: dict[str, str] = {}
        for item in raw_statuses:
            if not isinstance(item, dict):
                return CIDecision(
                    verdict="CI_ERROR",
                    repo_slug=repo_slug,
                    target_sha=sha,
                    required_checks=list(required_checks),
                    reasons=["malformed commit status payload: non-object status entry"],
                )
            ctx = str(item.get("context") or "").strip()
            if not ctx:
                return CIDecision(
                    verdict="CI_ERROR",
                    repo_slug=repo_slug,
                    target_sha=sha,
                    required_checks=list(required_checks),
                    reasons=["malformed commit status payload: missing context"],
                )
            state = str(item.get("state") or "").strip().lower()
            if ctx not in latest_status:
                latest_status[ctx] = state
        for ctx, state in sorted(latest_status.items()):
            if state == "success":
                continue
            if state == "pending":
                pending.append(f"commit_status_pending: {ctx}")
            else:
                failed.append(f"commit_status_failed: {ctx} (state={state or 'unknown'})")

    if failed:
        return CIDecision(
            verdict="CI_FAILED",
            repo_slug=repo_slug,
            target_sha=sha,
            required_checks=list(required_checks),
            reasons=sorted(set(failed)),
        )
    if pending:
        return CIDecision(
            verdict="CI_PENDING",
            repo_slug=repo_slug,
            target_sha=sha,
            required_checks=list(required_checks),
            reasons=sorted(set(pending)),
        )
    return CIDecision(
        verdict="CI_GREEN",
        repo_slug=repo_slug,
        target_sha=sha,
        required_checks=list(required_checks),
        reasons=[],
    )


def _validate_state_dir(base_dir: Path) -> Path:
    """Validate `base_dir` is a real directory (not a symlink at leaf) without dereferencing child links."""
    try:
        st = os.lstat(base_dir)
    except OSError as exc:
        raise RuntimeError(f"state directory does not exist: {base_dir}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise RuntimeError(f"state directory is missing or symlink: {base_dir}")
    return base_dir


def _safe_child_path(base_dir: Path, filename: str) -> Path:
    """Construct `<base_dir>/<filename>` WITHOUT following symlinks on `base_dir` or `filename`."""
    _validate_state_dir(base_dir)
    if (
        "/" in filename
        or "\\" in filename
        or "\0" in filename
        or filename in ("", ".", "..")
    ):
        raise ValueError(f"unsafe state filename: {filename!r}")
    candidate = base_dir / filename
    try:
        cst = os.lstat(candidate)
    except FileNotFoundError:
        return candidate
    if stat.S_ISLNK(cst.st_mode):
        raise RuntimeError(f"refusing symlink state file: {candidate}")
    if not stat.S_ISREG(cst.st_mode):
        raise RuntimeError(f"refusing non-regular state file: {candidate}")
    return candidate


def _atomic_write_json_file(target: Path, payload: dict[str, object]) -> None:
    parent = _validate_state_dir(target.parent)
    try:
        tst = os.lstat(target)
        if stat.S_ISLNK(tst.st_mode) or not stat.S_ISREG(tst.st_mode):
            raise RuntimeError(f"refusing to overwrite symlink or non-regular state file: {target}")
    except FileNotFoundError:
        pass
    encoded = (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    fd, tmp_str = tempfile.mkstemp(dir=str(parent), prefix=f".{target.name}.")
    tmp_path = Path(tmp_str)
    try:
        try:
            os.fchmod(fd, 0o644)
            os.write(fd, encoded)
            os.fsync(fd)
        finally:
            os.close(fd)
        # Re-check via lstat immediately before replace to reject symlink target.
        try:
            tst2 = os.lstat(target)
            if stat.S_ISLNK(tst2.st_mode) or not stat.S_ISREG(tst2.st_mode):
                raise RuntimeError(f"refusing to overwrite symlink or non-regular state file: {target}")
        except FileNotFoundError:
            pass
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _has_owner_approval(state_dir: Path, source: str, target_sha: str) -> bool:
    if source not in SOURCE_PROFILES or not _SHA40_RE.match(target_sha):
        return False
    marker = _safe_child_path(state_dir, f"{source}-owner-approved-{target_sha}")
    try:
        mst = os.lstat(marker)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(mst.st_mode) or not stat.S_ISREG(mst.st_mode):
        raise RuntimeError(f"refusing symlink or non-regular owner-approval marker: {marker}")
    return True


def _persist_owner_queue_state(
    state_dir: Path,
    decision: GuardDecision,
    *,
    preserve_diff_hold_on_only_ci: bool = False,
) -> None:
    if decision.source not in SOURCE_PROFILES:
        raise ValueError(f"unknown source {decision.source!r}")
    target = _safe_child_path(state_dir, f"{decision.source}-needs-owner.json")
    needs_owner = decision.verdict == "NEEDS_OWNER" or decision.ci_verdict == "CI_FAILED"
    if not needs_owner:
        if preserve_diff_hold_on_only_ci and target.exists():
            try:
                existing = json.loads(target.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                existing = {}
            if isinstance(existing, dict) and existing.get("verdict") == "NEEDS_OWNER":
                return
        target.unlink(missing_ok=True)
        return
    reasons = list(decision.owner_reasons)
    if decision.ci_verdict == "CI_FAILED":
        reasons.extend(decision.ci_reasons)
    payload: dict[str, object] = {
        "source": decision.source,
        "needs_owner": True,
        "verdict": decision.verdict,
        "ci_verdict": decision.ci_verdict,
        "prod_sha": decision.prod_sha,
        "target_sha": decision.target_sha,
        "owner_reasons": sorted(set(reasons)),
        "updated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    _atomic_write_json_file(target, payload)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Unified Safe Auto-Deliver diff classifier and GitHub CI verifier."
    )
    parser.add_argument(
        "--source",
        default="sofascore",
        choices=KNOWN_SOURCES,
        help="Contour source identifier (default: sofascore)",
    )
    parser.add_argument("--repo", type=Path, help="Path to git repository")
    parser.add_argument("--prod-sha", help="Currently deployed production SHA")
    parser.add_argument("--target-sha", default="HEAD", help="Candidate SHA (default: HEAD)")
    parser.add_argument(
        "--check-ci",
        action="store_true",
        help="Verify green GitHub CI check-runs/statuses on resolved 40-char target SHA",
    )
    parser.add_argument(
        "--only-ci",
        action="store_true",
        help="Run only GitHub CI verification on target SHA (skip diff classification)",
    )
    parser.add_argument(
        "--github-repo",
        default=None,
        help="GitHub owner/repo slug (defaults to AUTO_DELIVER_GITHUB_REPO or git remote origin)",
    )
    parser.add_argument(
        "--gh-bin",
        default=None,
        help="Path to gh CLI binary (defaults to AUTO_DELIVER_GH_BIN or 'gh')",
    )
    parser.add_argument(
        "--required-check",
        action="append",
        dest="required_checks",
        default=None,
        help="Required GitHub check-run name (repeatable; default: unit-suite)",
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="Optional state directory for <source>-needs-owner.json and <source>-owner-approved-<sha>",
    )
    parser.add_argument(
        "--read-only-state",
        action="store_true",
        help="Inspect <source>-owner-approved-<sha> in --state-dir without writing/removing state files",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    return parser


def _emit(decision: GuardDecision, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(asdict(decision), ensure_ascii=False, indent=2))
        return
    ci_suffix = "" if decision.ci_verdict == "NOT_CHECKED" else f" [ci={decision.ci_verdict}]"
    prod_short = decision.prod_sha[:8] if decision.prod_sha else "-"
    targ_short = decision.target_sha[:8] if decision.target_sha else "-"
    print(f"{decision.verdict}{ci_suffix} ({decision.source}: {prod_short}..{targ_short})")
    for reason in decision.owner_reasons:
        print(f"  - {reason}")
    for reason in decision.ci_reasons:
        print(f"  - {reason}")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    gh_bin = (args.gh_bin or os.environ.get("AUTO_DELIVER_GH_BIN") or "gh").strip()
    req_checks = tuple(args.required_checks) if args.required_checks else ("unit-suite",)
    persist_state = args.state_dir is not None and not args.read_only_state

    try:
        if args.state_dir is not None:
            _validate_state_dir(args.state_dir)

        if args.only_ci:
            resolved_target = args.target_sha.strip()
            if args.repo is not None and not _SHA40_RE.match(resolved_target):
                resolved_target = _git(args.repo, "rev-parse", f"{resolved_target}^{{commit}}").strip()
            slug = resolve_github_repo_slug(args.repo, args.github_repo)
            ci = verify_commit_ci(
                slug,
                resolved_target,
                gh_bin=gh_bin,
                required_checks=req_checks,
            )
            decision = GuardDecision(
                verdict="AUTO_SAFE",
                source=args.source,
                prod_sha=(args.prod_sha or ""),
                target_sha=ci.target_sha,
                source_paths=[],
                owner_reasons=[],
                ci_verdict=ci.verdict,
                ci_reasons=ci.reasons,
            )
            if persist_state and ci.verdict in ("CI_GREEN", "CI_FAILED"):
                _persist_owner_queue_state(
                    args.state_dir,
                    decision,
                    preserve_diff_hold_on_only_ci=True,
                )
            _emit(decision, as_json=args.json)
            if ci.verdict == "CI_GREEN":
                return 0
            if ci.verdict == "CI_PENDING":
                return 11
            if ci.verdict == "CI_FAILED":
                return 12
            return 2

        if args.repo is None or not args.prod_sha:
            print("safe_auto_deliver_guard: --repo and --prod-sha are required", file=sys.stderr)
            return 2

        decision = evaluate_repo(
            args.repo,
            args.prod_sha,
            args.target_sha,
            source=args.source,
        )

        if (
            decision.verdict == "NEEDS_OWNER"
            and args.state_dir is not None
            and _has_owner_approval(args.state_dir, args.source, decision.target_sha)
        ):
            decision = GuardDecision(
                verdict="OWNER_APPROVED",
                source=decision.source,
                prod_sha=decision.prod_sha,
                target_sha=decision.target_sha,
                source_paths=decision.source_paths,
                owner_reasons=decision.owner_reasons,
            )

        if decision.verdict == "NEEDS_OWNER":
            if persist_state:
                _persist_owner_queue_state(args.state_dir, decision)
            _emit(decision, as_json=args.json)
            return 10

        if args.check_ci:
            slug = resolve_github_repo_slug(args.repo, args.github_repo)
            ci = verify_commit_ci(
                slug,
                decision.target_sha,
                gh_bin=gh_bin,
                required_checks=req_checks,
            )
            decision = GuardDecision(
                verdict=decision.verdict,
                source=decision.source,
                prod_sha=decision.prod_sha,
                target_sha=decision.target_sha,
                source_paths=decision.source_paths,
                owner_reasons=decision.owner_reasons,
                ci_verdict=ci.verdict,
                ci_reasons=ci.reasons,
            )
            if ci.verdict == "CI_PENDING":
                _emit(decision, as_json=args.json)
                return 11
            if ci.verdict == "CI_FAILED":
                if persist_state:
                    _persist_owner_queue_state(args.state_dir, decision)
                _emit(decision, as_json=args.json)
                return 12
            if ci.verdict != "CI_GREEN":
                _emit(decision, as_json=args.json)
                return 2

        if persist_state:
            _persist_owner_queue_state(args.state_dir, decision)
        _emit(decision, as_json=args.json)
        return 0
    except (RuntimeError, ValueError) as exc:
        print(f"safe_auto_deliver_guard: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
