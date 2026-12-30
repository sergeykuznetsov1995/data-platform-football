#!/usr/bin/env python3
"""Strictly read-only audit of .local/tasks/, stopped Docker containers, and worktrees.

Produces a JSON and Markdown report classifying every entry as PROTECTED or
SAFE_TO_DELETE. Never modifies or removes any file, container, or volume.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

GIB = 1024**3


def _dir_allocated_bytes(path: Path) -> int:
    """Fast allocated disk usage (uses `du -x -s -B1` with os.scandir fallback)."""
    try:
        proc = subprocess.run(
            ["du", "-x", "-s", "-B1", "--", str(path)],
            capture_output=True,
            text=True,
            timeout=60,
            errors="replace",
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return int(proc.stdout.split()[0])
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    try:
        st = os.lstat(path)
    except OSError:
        return 0
    if not os.path.isdir(path) or os.path.islink(path):
        return st.st_blocks * 512
    total = st.st_blocks * 512
    stack = [str(path)]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    try:
                        est = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    total += est.st_blocks * 512
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
        except OSError:
            continue
    return total


def _run_cmd(args: list[str], timeout: int = 30) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout,
            errors="replace",
        )
        return proc.returncode, proc.stdout
    except (OSError, subprocess.TimeoutExpired):
        return 1, ""


def _read_text_safe(path: Path, max_bytes: int = 512_000) -> str:
    try:
        with path.open("rb") as fh:
            return fh.read(max_bytes).decode("utf-8", errors="replace")
    except OSError:
        return ""


def _collect_reference_corpus(
    *,
    handoffs_dir: Path,
    text_dirs: list[Path],
    docker_inspect_text: str,
    crontab_text: str,
) -> list[tuple[str, str]]:
    """Return list of (source_label, text) pairs scanned for `.local/tasks/<name>` refs."""
    corpus: list[tuple[str, str]] = []
    if crontab_text:
        corpus.append(("crontab", crontab_text))
    if docker_inspect_text:
        corpus.append(("docker", docker_inspect_text))
    if handoffs_dir.is_dir():
        for p in sorted(handoffs_dir.glob("*-latest.md")):
            corpus.append((f"handoff:{p.name}", _read_text_safe(p)))
    for d in text_dirs:
        if not d.is_dir():
            continue
        for root, dirs, files in os.walk(d):
            dirs[:] = [x for x in dirs if x != "__pycache__"]
            for fname in files:
                if fname.endswith((".py", ".sh", ".service", ".timer", ".yaml", ".yml", ".conf")) or d == Path("/etc/cron.d"):
                    fp = Path(root) / fname
                    corpus.append((f"host:{fp}", _read_text_safe(fp)))
    return corpus


def _find_refs(name: str, corpus: list[tuple[str, str]]) -> list[str]:
    needle = f".local/tasks/{name}"
    needle_slash = f".local/tasks/{name}/"
    hits: list[str] = []
    for label, text in corpus:
        if needle_slash in text or (needle in text and _exact_boundary(text, needle)):
            hits.append(label)
    return hits


def _exact_boundary(text: str, needle: str) -> bool:
    idx = 0
    nlen = len(needle)
    while True:
        pos = text.find(needle, idx)
        if pos < 0:
            return False
        end = pos + nlen
        if end >= len(text) or text[end] in ('/', ' ', '\t', '\n', '\r', '"', "'", ')', ']', '}', ',', ';', ':'):
            return True
        idx = pos + 1


def _collect_docker_info() -> tuple[str, list[dict[str, Any]], str, bool]:
    rc_ps, ps_out = _run_cmd(["docker", "ps", "-aq"], timeout=15)
    if rc_ps != 0:
        return "", [], "", False
    if not ps_out.strip():
        _, df_out = _run_cmd(["docker", "system", "df"], timeout=60)
        return "", [], df_out.strip(), True
    cids = ps_out.split()
    rc_ins, ins_out = _run_cmd(["docker", "inspect", *cids], timeout=30)
    if rc_ins != 0 or not ins_out.strip():
        return "", [], "", False
    inspect_lines: list[str] = []
    stopped: list[dict[str, Any]] = []
    try:
        objs = json.loads(ins_out)
    except ValueError:
        return "", [], "", False
    for obj in objs:
        name = str(obj.get("Name") or "").lstrip("/")
        state = str((obj.get("State") or {}).get("Status") or "unknown")
        cfg = obj.get("Config") or {}
        labels = cfg.get("Labels") or {}
        project = str(labels.get("com.docker.compose.project") or "")
        cfgs = str(labels.get("com.docker.compose.project.config_files") or "")
        wdir = str(labels.get("com.docker.compose.project.working_dir") or "")
        cmd_parts = [str(x) for x in (cfg.get("Entrypoint") or [])] + [str(x) for x in (cfg.get("Cmd") or [])]
        mounts = [str(m.get("Source") or "") for m in (obj.get("Mounts") or [])]
        inspect_lines.append(f"{name} {cfgs} {wdir} " + " ".join(cmd_parts) + " " + " ".join(mounts))
        if state != "running":
            stopped.append(
                {
                    "name": name,
                    "image": str(cfg.get("Image") or ""),
                    "status": state,
                    "exit_code": (obj.get("State") or {}).get("ExitCode"),
                    "finished_at": str((obj.get("State") or {}).get("FinishedAt") or ""),
                    "project": project,
                    "has_local_ref": ".local/" in cfgs or ".local/" in wdir or any(".local/" in m for m in mounts),
                }
            )
    _, df_out = _run_cmd(["docker", "system", "df"], timeout=60)
    return "\n".join(inspect_lines), stopped, df_out.strip(), True


def _collect_worktrees(repo_root: Path, active_branches: set[str], *, gh_ok: bool = True) -> list[dict[str, Any]]:
    wt_root = repo_root / ".local" / "worktrees"
    if not wt_root.is_dir():
        return []
    rc, out = _run_cmd(["git", "-C", str(repo_root), "--no-optional-locks", "worktree", "list", "--porcelain"], timeout=15)
    registered: dict[str, dict[str, str]] = {}
    if rc == 0:
        cur: dict[str, str] = {}
        for line in out.splitlines() + [""]:
            if not line.strip():
                if "worktree" in cur:
                    resolved = str(Path(cur["worktree"]).resolve())
                    registered[resolved] = cur
                cur = {}
            elif line.startswith("worktree "):
                cur["worktree"] = line.split(" ", 1)[1].strip()
            elif line.startswith("branch "):
                cur["branch"] = line.split(" ", 1)[1].strip().removeprefix("refs/heads/")
    items: list[dict[str, Any]] = []
    for entry in sorted(wt_root.iterdir(), key=lambda p: p.name):
        if not entry.is_dir():
            continue
        meta = registered.get(str(entry.resolve()), {})
        branch = meta.get("branch", "")
        is_active = bool(branch and branch in active_branches) or entry.name.startswith("infra-")
        if is_active:
            cls = "PROTECTED"
        elif not gh_ok:
            cls = "UNKNOWN_UNVERIFIED"
        else:
            cls = "REVIEW_FOR_PRUNE"
        items.append(
            {
                "name": entry.name,
                "path": str(entry),
                "registered_git_worktree": bool(meta),
                "branch": branch,
                "classification": cls,
            }
        )
    return items


def audit_tasks(
    *,
    tasks_dir: Path,
    keep_days: int,
    corpus: list[tuple[str, str]],
    measure_sizes: bool = True,
    now_ts: float | None = None,
    sources_complete: bool = True,
    source_warnings: list[str] | None = None,
) -> dict[str, Any]:
    now = now_ts if now_ts is not None else time.time()
    cutoff_sec = keep_days * 86400
    protected: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    unknown: list[dict[str, Any]] = []
    warnings = list(source_warnings or [])

    if not tasks_dir.is_dir():
        return {
            "total_entries": 0,
            "keep_days": keep_days,
            "protected_count": 0,
            "protected_bytes": 0,
            "protected_gib": 0.0,
            "safe_to_delete_count": 0,
            "safe_bytes": 0,
            "safe_gib": 0.0,
            "unknown_count": 0,
            "unknown_bytes": 0,
            "unknown_gib": 0.0,
            "source_warnings": warnings,
            "top_safe_to_delete": [],
            "top_protected": [],
            "safe_to_delete": [],
            "protected": [],
            "unknown": [],
        }

    for entry in sorted(tasks_dir.iterdir(), key=lambda p: p.name):
        try:
            st = os.lstat(entry)
        except OSError:
            continue
        age_days = max(0.0, (now - st.st_mtime) / 86400.0)
        reasons: list[str] = []
        if entry.name.startswith("infra-"):
            reasons.append("active_infra_task")
        if (now - st.st_mtime) < cutoff_sec:
            reasons.append(f"recent<{keep_days}d")
        refs = _find_refs(entry.name, corpus)
        if refs:
            reasons.extend(refs[:5])
        size_bytes = _dir_allocated_bytes(entry) if measure_sizes else 0
        rec = {
            "name": entry.name,
            "is_dir": entry.is_dir() and not entry.is_symlink(),
            "age_days": round(age_days, 1),
            "size_bytes": size_bytes,
            "size_gib": round(size_bytes / GIB, 3),
            "reasons": reasons,
        }
        if reasons:
            protected.append(rec)
        elif not sources_complete:
            rec["reasons"] = [f"unverified_sources:{','.join(warnings)}"]
            unknown.append(rec)
        else:
            candidates.append(rec)

    candidates.sort(key=lambda r: r["size_bytes"], reverse=True)
    protected.sort(key=lambda r: r["size_bytes"], reverse=True)
    unknown.sort(key=lambda r: r["size_bytes"], reverse=True)
    safe_bytes = sum(r["size_bytes"] for r in candidates)
    prot_bytes = sum(r["size_bytes"] for r in protected)
    unk_bytes = sum(r["size_bytes"] for r in unknown)
    return {
        "total_entries": len(protected) + len(candidates) + len(unknown),
        "keep_days": keep_days,
        "protected_count": len(protected),
        "protected_bytes": prot_bytes,
        "protected_gib": round(prot_bytes / GIB, 2),
        "safe_to_delete_count": len(candidates),
        "safe_bytes": safe_bytes,
        "safe_gib": round(safe_bytes / GIB, 2),
        "unknown_count": len(unknown),
        "unknown_bytes": unk_bytes,
        "unknown_gib": round(unk_bytes / GIB, 2),
        "source_warnings": warnings,
        "top_safe_to_delete": candidates[:25],
        "top_protected": protected[:25],
        "safe_to_delete": candidates,
        "protected": protected,
        "unknown": unknown,
    }


def render_markdown(report: dict[str, Any]) -> str:
    tasks = report["tasks"]
    stopped = report["stopped_containers"]
    wts = report["worktrees"]
    warnings = tasks.get("source_warnings") or []
    lines = [
        "# Инвентаризация очистки (read-only)",
        "",
        f"- **Сформировано (UTC):** `{report['generated_at_utc']}`",
        f"- **Порог свежести `.local/tasks/`:** `{tasks['keep_days']}` дн.",
    ]
    if warnings:
        lines.append(f"- **Предупреждения (fail-closed):** `{', '.join(warnings)}`")
    lines.extend(
        [
            "",
            "## Сводка по `.local/tasks/`",
            "",
            "| Категория | Записей | Объём (ГиБ) |",
            "| --- | ---: | ---: |",
            f"| `SAFE_TO_DELETE` (старше {tasks['keep_days']} дн., без ссылок) | {tasks['safe_to_delete_count']} | {tasks['safe_gib']:.2f} |",
            f"| `UNKNOWN_UNVERIFIED` (неполные источники ссылок) | {tasks.get('unknown_count', 0)} | {tasks.get('unknown_gib', 0.0):.2f} |",
            f"| `PROTECTED` (свежие или со ссылками) | {tasks['protected_count']} | {tasks['protected_gib']:.2f} |",
            f"| **Итого** | **{tasks['total_entries']}** | **{tasks['safe_gib'] + tasks.get('unknown_gib', 0.0) + tasks['protected_gib']:.2f}** |",
            "",
            "## Топ-25 кандидатов на удаление (`SAFE_TO_DELETE`)",
            "",
            "| Папка / файл | Возраст (дн.) | Объём (ГиБ) |",
            "| --- | ---: | ---: |",
        ]
    )
    for r in tasks["top_safe_to_delete"]:
        lines.append(f"| `{r['name']}` | {r['age_days']:.1f} | {r['size_gib']:.3f} |")

    lines.extend(
        [
            "",
            "## Топ-25 защищённых (`PROTECTED`)",
            "",
            "| Папка / файл | Возраст (дн.) | Объём (ГиБ) | Причины защиты |",
            "| --- | ---: | ---: | --- |",
        ]
    )
    for r in tasks["top_protected"]:
        lines.append(f"| `{r['name']}` | {r['age_days']:.1f} | {r['size_gib']:.3f} | {', '.join(r['reasons'])} |")

    lines.extend(
        [
            "",
            f"## Остановленные контейнеры Docker ({len(stopped)})",
            "",
            "| Контейнер | Проект | Статус | Ссылка на `.local/` |",
            "| --- | --- | --- | --- |",
        ]
    )
    for c in stopped:
        lines.append(
            f"| `{c['name']}` | `{c['project']}` | `{c['status']}` (rc={c['exit_code']}) | {'да' if c['has_local_ref'] else 'нет'} |"
        )

    lines.extend(
        [
            "",
            f"## Рабочие деревья `.local/worktrees/` ({len(wts)})",
            "",
            "| Дерево | Ветка | В git worktree | Статус |",
            "| --- | --- | --- | --- |",
        ]
    )
    for w in wts:
        lines.append(
            f"| `{w['name']}` | `{w['branch']}` | {'да' if w['registered_git_worktree'] else 'нет'} | `{w['classification']}` |"
        )

    if report.get("docker_system_df"):
        lines.extend(["", "## `docker system df`", "", "```text", report["docker_system_df"], "```"])

    lines.append("")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Read-only audit of .local/tasks/, stopped containers, and worktrees.")
    p.add_argument("--repo-root", type=Path, default=Path("/root/data-platform-football"))
    p.add_argument("--keep-days", type=int, default=14)
    p.add_argument("--handoffs-dir", type=Path, default=Path("/root/handoffs"))
    p.add_argument("--skip-docker", action="store_true")
    p.add_argument("--skip-sizes", action="store_true")
    p.add_argument("--active-branches", default="", help="Comma-separated branch names to mark PROTECTED")
    p.add_argument("--json-out", type=Path, default=None)
    p.add_argument("--md-out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    active_branches = {b.strip() for b in args.active_branches.split(",") if b.strip()}
    gh_ok = True
    source_warnings: list[str] = []

    if not active_branches and not args.skip_docker:
        rc_pr, pr_out = _run_cmd(
            ["gh", "pr", "list", "--repo", "sergeykuznetsov1995/data-platform-football", "--state", "open", "--json", "headRefName"],
            timeout=15,
        )
        if rc_pr == 0 and pr_out.strip():
            try:
                for item in json.loads(pr_out):
                    if item.get("headRefName"):
                        active_branches.add(str(item["headRefName"]))
            except ValueError:
                gh_ok = False
                source_warnings.append("gh_pr_list_parse_error")
        else:
            gh_ok = False
            source_warnings.append("gh_pr_list_unavailable")

    if args.skip_docker:
        docker_text, stopped, docker_df = "", [], ""
        crontab_text = ""
        text_dirs: list[Path] = []
        sources_complete = True
    else:
        docker_text, stopped, docker_df, docker_ok = _collect_docker_info()
        if not docker_ok:
            source_warnings.append("docker_inspect_unavailable")
        rc_cron, crontab_text = _run_cmd(["crontab", "-l"], timeout=10)
        cron_ok = rc_cron == 0
        if not cron_ok:
            crontab_text = ""
            source_warnings.append("crontab_unavailable")
        sources_complete = docker_ok and cron_ok
        text_dirs = [Path("/etc/systemd/system"), Path("/etc/cron.d"), Path("/root/watchdog"), Path("/usr/local/libexec")]

    corpus = _collect_reference_corpus(
        handoffs_dir=args.handoffs_dir,
        text_dirs=text_dirs,
        docker_inspect_text=docker_text,
        crontab_text=crontab_text,
    )
    tasks_report = audit_tasks(
        tasks_dir=args.repo_root / ".local" / "tasks",
        keep_days=args.keep_days,
        corpus=corpus,
        measure_sizes=not args.skip_sizes,
        sources_complete=sources_complete,
        source_warnings=[w for w in source_warnings if w != "gh_pr_list_unavailable" and w != "gh_pr_list_parse_error"],
    )
    worktrees_report = _collect_worktrees(args.repo_root, active_branches, gh_ok=gh_ok)

    report = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tasks": tasks_report,
        "stopped_containers": stopped,
        "worktrees": worktrees_report,
        "source_warnings": source_warnings,
        "docker_system_df": docker_df,
    }

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_text = render_markdown(report)
    if args.md_out is not None:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(md_text, encoding="utf-8")

    print(
        f"READ-ONLY AUDIT: safe_to_delete={tasks_report['safe_to_delete_count']} ({tasks_report['safe_gib']:.2f} GiB), "
        f"unknown={tasks_report['unknown_count']} ({tasks_report['unknown_gib']:.2f} GiB), "
        f"protected={tasks_report['protected_count']} ({tasks_report['protected_gib']:.2f} GiB), "
        f"stopped_containers={len(stopped)}, worktrees={len(worktrees_report)}, warnings={source_warnings}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
