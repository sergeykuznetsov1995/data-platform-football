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
import subprocess
import sys
import tempfile
from dataclasses import asdict, dataclass, field
from pathlib import Path

_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_GITHUB_SLUG_RE = re.compile(
    r"github\.com[:/](?P<owner>[A-Za-z0-9_.-]+)/(?P<repo>[A-Za-z0-9_.-]+?)(?:\.git)?/?$"
)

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
    manifest_schema_files: tuple[str, ...] = ()
    extra_source_files: tuple[str, ...] = ()
    policy_files: tuple[str, ...] = ()
    allowed_deploy_code_prefixes: tuple[str, ...] = ()


SOURCE_PROFILES: dict[str, SourceProfile] = {
    "sofascore": SourceProfile(
        source_id="sofascore",
        whole_tree_contour=True,
        manifest_schema_files=("scrapers/sofascore/manifest.py",),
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
        policy_files=("configs/transfermarkt/workload_policy.json",),
    ),
    "fotmob": SourceProfile(
        source_id="fotmob",
        whole_tree_contour=True,
        strict_contract_files=("scrapers/fotmob/catalog_contract.py",),
        policy_files=("configs/fotmob/workload_policy.json",),
    ),
    "espn": SourceProfile(
        source_id="espn",
        whole_tree_contour=True,
        strict_contract_files=("scrapers/espn/parser_contracts.py",),
        policy_files=(
            "configs/espn/workload_policy.json",
            "configs/espn/transport_policy.json",
        ),
        allowed_deploy_code_prefixes=("deploy/espn/dags/", "deploy/espn/systemd/"),
    ),
    "whoscored": SourceProfile(
        source_id="whoscored",
        whole_tree_contour=True,
        strict_contract_files=(
            "scrapers/whoscored/runtime_contract.py",
            "scrapers/whoscored/runtime_contract.lock",
        ),
        policy_files=("configs/whoscored/workload_policy.json",),
    ),
    "fbref": SourceProfile(
        source_id="fbref",
        whole_tree_contour=True,
        strict_contract_files=("scrapers/fbref/typed_bronze.py",),
        policy_files=("configs/fbref/workload_policy.json",),
    ),
    # ClubElo and Understat perform source-only file overlays into the shared tree
    # without writing shared core files (compatibility is checked separately against live tree).
    "clubelo": SourceProfile(
        source_id="clubelo",
        whole_tree_contour=False,
        manifest_schema_files=("scrapers/clubelo/parse.py",),
        policy_files=("configs/clubelo/workload_policy.json",),
    ),
    "understat": SourceProfile(
        source_id="understat",
        whole_tree_contour=False,
        strict_contract_files=("scrapers/understat/contracts.py",),
        manifest_schema_files=("scrapers/understat/manifest.py",),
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
            r"[a-z0-9_]+_pool)\b|\bpool\s*="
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
    r"|\b(?:COLUMNS|SCHEMA|TABLE_SCHEMAS|BRONZE_TABLES)\s*="
    r"|\bpa\.(?:field|schema|int\d+|uint\d+|float\d+|string|large_string|bool_|timestamp|date\d+|list_|struct|decimal\d*)\s*\("
    r"|\b(?:TableContract|ColumnSpec)\s*\(",
    re.IGNORECASE,
)

_POLICY_FILENAME_RE = re.compile(
    r"(?:workload_policy|transport_policy|policy|budget|rate_limit|campaign).*\.json$",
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
    if norm in profile.extra_source_files or norm in profile.strict_contract_files:
        return True
    if norm.startswith((f"scrapers/{src}/", f"configs/{src}/", f"deploy/{src}/")):
        return True
    if norm.startswith(("dags/", "dags/scripts/", "dags/utils/", "scripts/", "transform/")) and (
        src in Path(norm).name.lower() or f"/{src}/" in f"/{norm.lower()}"
    ):
        return True
    if norm.startswith("tests/") and norm.endswith(".py") and src in norm.lower():
        return True
    return False


def _is_shared_code_path(path: str) -> bool:
    norm = _norm_path(path)
    if not norm:
        return False
    if norm.startswith(
        (
            "scrapers/base/",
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
        return True
    if norm in {
        "scrapers/__init__.py",
        "scripts/proxy_filter/filter_proxy.py",
        "dags/.airflowignore",
        "compose.yaml",
        ".env.example",
        "pyproject.toml",
        "requirements.txt",
        "requirements-ci.txt",
    }:
        return True
    if norm.startswith("dags/utils/") and norm.endswith(".py"):
        fname = Path(norm).name.lower()
        if not any(tok in fname for tok in ALL_SOURCE_TOKENS):
            return True
    return False


def _is_silver_or_gold_transform_path(path: str) -> bool:
    norm = _norm_path(path)
    if norm.startswith(("dags/dag_transform_", "dags/sql/", "transform/")):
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
    if norm.startswith(f"configs/{profile.source_id}/") and _POLICY_FILENAME_RE.search(Path(norm).name):
        return True
    return False


def _unquote_git_diff_path(token: str) -> str:
    tok = token.strip()
    if len(tok) >= 2 and tok[0] == '"' and tok[-1] == '"':
        tok = tok[1:-1].replace('\\"', '"').replace("\\\\", "\\")
    return tok


def _parse_diff_header_target(header_line: str) -> str | None:
    # Format: diff --git a/<path> b/<path> (or quoted paths)
    body = header_line[len("diff --git ") :].strip()
    match = re.match(r'^(?:"a/((?:[^"\\]|\\.)+)"|a/(\S+))\s+(?:"b/((?:[^"\\]|\\.)+)"|b/(\S+))$', body)
    if not match:
        parts = body.split()
        if len(parts) >= 2:
            raw_b = _unquote_git_diff_path(parts[-1])
            return raw_b[2:] if raw_b.startswith("b/") else raw_b
        return None
    b_quoted, b_plain = match.group(3), match.group(4)
    raw = b_quoted if b_quoted is not None else (b_plain or "")
    return raw.replace('\\"', '"').replace("\\\\", "\\")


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
        if current_file is None:
            continue
        if line.startswith("@@"):
            in_hunk = True
            continue
        if not in_hunk:
            # Skip git file metadata headers (`index`, `--- a/...`, `+++ b/...`, `new file mode`, etc.)
            continue
        if line.startswith("\\ No newline at end of file"):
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

    norm_paths = sorted({_norm_path(p) for p in changed_paths if _norm_path(p)})
    source_paths = [p for p in norm_paths if _is_source_path(profile, p)]
    shared_paths = [p for p in norm_paths if _is_shared_code_path(p)] if profile.whole_tree_contour else []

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
        if fpath in profile.manifest_schema_files and _MANIFEST_SCHEMA_RE.search(joined):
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
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "--no-optional-locks", *args],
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
        "--name-only",
        f"{resolved_prod}..{resolved_target}",
    )
    changed_paths = [line for line in names_out.splitlines() if line.strip()]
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


def _gh_api_json(gh_bin: str, endpoint: str, *, timeout: float = 30.0) -> dict[str, object]:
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
        payload = json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError(f"gh api returned invalid JSON on {endpoint}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"gh api returned non-object JSON on {endpoint}")
    return payload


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
        checks_payload = _gh_api_json(
            gh_bin,
            f"repos/{repo_slug}/commits/{sha}/check-runs?per_page=100",
            timeout=timeout,
        )
        status_payload = _gh_api_json(
            gh_bin,
            f"repos/{repo_slug}/commits/{sha}/status",
            timeout=timeout,
        )
    except RuntimeError as exc:
        return CIDecision(
            verdict="CI_ERROR",
            repo_slug=repo_slug,
            target_sha=sha,
            required_checks=list(required_checks),
            reasons=[str(exc)],
        )

    raw_runs = checks_payload.get("check_runs")
    if not isinstance(raw_runs, list):
        return CIDecision(
            verdict="CI_ERROR",
            repo_slug=repo_slug,
            target_sha=sha,
            required_checks=list(required_checks),
            reasons=["malformed check-runs payload: missing check_runs list"],
        )

    # Deduplicate reruns on the same commit SHA by keeping the highest check-run id per check name.
    latest_by_name: dict[str, dict[str, object]] = {}
    for idx, item in enumerate(raw_runs):
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        run_id_raw = item.get("id")
        run_id = int(run_id_raw) if isinstance(run_id_raw, int) else idx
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

    raw_statuses = status_payload.get("statuses")
    if isinstance(raw_statuses, list) and raw_statuses:
        latest_status: dict[str, str] = {}
        for item in raw_statuses:
            if not isinstance(item, dict):
                continue
            ctx = str(item.get("context") or "").strip()
            state = str(item.get("state") or "").lower()
            if ctx and ctx not in latest_status:
                latest_status[ctx] = state
        for ctx, state in sorted(latest_status.items()):
            if state in ("failure", "error"):
                failed.append(f"commit_status_failed: {ctx} (state={state})")
            elif state == "pending":
                pending.append(f"commit_status_pending: {ctx}")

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


def _safe_child_path(base_dir: Path, filename: str) -> Path:
    if "/" in filename or "\\" in filename or filename in ("", ".", ".."):
        raise ValueError(f"unsafe state filename: {filename!r}")
    resolved_base = base_dir.resolve()
    candidate = (resolved_base / filename).resolve()
    if not candidate.is_relative_to(resolved_base):
        raise ValueError(f"path escapes state_dir: {filename!r}")
    return candidate


def _atomic_write_json_file(target: Path, payload: dict[str, object]) -> None:
    parent = target.parent
    if not parent.is_dir() or parent.is_symlink():
        raise RuntimeError(f"state directory is missing or symlink: {parent}")
    if target.is_symlink():
        raise RuntimeError(f"refusing to overwrite symlink state file: {target}")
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
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _has_owner_approval(state_dir: Path, source: str, target_sha: str) -> bool:
    if source not in SOURCE_PROFILES or not _SHA40_RE.match(target_sha):
        return False
    if not state_dir.is_dir() or state_dir.is_symlink():
        return False
    marker = _safe_child_path(state_dir, f"{source}-owner-approved-{target_sha}")
    return marker.exists() and marker.is_file() and not marker.is_symlink()


def _persist_owner_queue_state(state_dir: Path, decision: GuardDecision) -> None:
    if decision.source not in SOURCE_PROFILES:
        raise ValueError(f"unknown source {decision.source!r}")
    target = _safe_child_path(state_dir, f"{decision.source}-needs-owner.json")
    needs_owner = decision.verdict == "NEEDS_OWNER" or decision.ci_verdict == "CI_FAILED"
    if not needs_owner:
        if target.is_symlink():
            raise RuntimeError(f"refusing to unlink symlink state file: {target}")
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

    try:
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
            if args.state_dir is not None and ci.verdict in ("CI_GREEN", "CI_FAILED"):
                _persist_owner_queue_state(args.state_dir, decision)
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
            if args.state_dir is not None:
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
                if args.state_dir is not None:
                    _persist_owner_queue_state(args.state_dir, decision)
                _emit(decision, as_json=args.json)
                return 12
            if ci.verdict != "CI_GREEN":
                _emit(decision, as_json=args.json)
                return 2

        if args.state_dir is not None:
            _persist_owner_queue_state(args.state_dir, decision)
        _emit(decision, as_json=args.json)
        return 0
    except (RuntimeError, ValueError) as exc:
        print(f"safe_auto_deliver_guard: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
