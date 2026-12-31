#!/usr/bin/env python3
"""Лёгкий сборщик страницы /status/ и утреннего светофора в Telegram (09:00 МСК).

Заменяет старый /root/watchdog/morning_report.py.
Строгий принцип: 0 запросов к Trino. Читает только procfs/cgroup, состояние Docker,
6 PostgreSQL-метабаз Airflow, локальные логи упавших задач и готовые JSON-файлы сторожей.

Режимы:
  python3 /root/watchdog/status_page.py                # обновить /data/status/{index.html,status.json}
  python3 /root/watchdog/status_page.py --notify       # обновить при необходимости + 1 светофор в Telegram
  python3 /root/watchdog/status_page.py --notify --dry-run  # напечатать утреннее сообщение без отправки
"""
from __future__ import annotations

import argparse
import fcntl
import glob
import html
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

MSK = ZoneInfo("Europe/Moscow")
STATUS_URL = "https://football.sk-vpn-2026.uk/status/"
DEFAULT_OUT_DIR = Path("/var/lib/docker/volumes/caddy_data/_data/status")
LOCK_PATH = Path("/root/watchdog/state/status_page.lock")
TG_ENV_PATH = Path("/root/.claude/telegram.env")
REPO_ROOT = Path("/root/data-platform-football")
HANDOFFS_DIR = Path("/root/handoffs")
OPENCODE_BIN = "/usr/bin/opencode"
OPENCODE_MODEL = "opencode/deepseek-v4.1-flash-free"

CONTROL_PLANE_SOURCES: tuple[tuple[str, str], ...] = (
    ("sofascore", "SofaScore"),
    ("fotmob", "FotMob"),
    ("whoscored", "WhoScored"),
    ("fbref", "FBref"),
    ("espn", "ESPN"),
    ("transfermarkt", "Transfermarkt"),
    ("clubelo", "ClubElo"),
    ("understat", "Understat"),
)

CORE_CONTAINERS = (
    "seaweedfs",
    "seaweedfs-s3",
    "seaweedfs-s3-proxy",
    "trino",
    "postgres",
    "lakekeeper",
    "caddy",
)
SCHEDULER_CONTAINERS = (
    "airflow-scheduler",
    "sofascore-airflow-scheduler",
    "fotmob-airflow-scheduler",
    "whoscored-airflow-scheduler",
    "espn-live-airflow-scheduler-1",
    "transfermarkt-airflow-scheduler",
)
PROXY_CONTAINERS = (
    "proxy_filter",
    "fbref_proxy_filter",
    "sofascore_gw_951",
    "sofascore_gw_history",
    "sofascore_gw_players",
    "transfermarkt_gw",
    "clubelo-gw-clubelo_proxy_filter-1",
)

def _dir_exists_safe(path: Path) -> bool:
    try:
        return path.is_dir()
    except OSError:
        return False


def _file_exists_safe(path: Path) -> bool:
    try:
        return path.is_file()
    except OSError:
        return False


def _resolve_whoscored_logs() -> Path:
    preferred = Path("/var/lib/dpf/whoscored/logs")
    return preferred if _dir_exists_safe(preferred) else Path("/root/whoscored-1017-runtime/logs")


def _resolve_clubelo_gw_state() -> Path:
    preferred = Path("/var/lib/dpf/clubelo/gateway-state")
    return preferred if _dir_exists_safe(preferred) else Path("/root/clubelo-runtime/gateway/state")


def _resolve_transfermarkt_logs() -> Path:
    preferred = Path("/var/lib/dpf/transfermarkt/logs")
    return preferred if _dir_exists_safe(preferred) else Path("/root/transfermarkt-runtime/logs")


def _resolve_transfermarkt_gw_state() -> Path:
    preferred = Path("/var/lib/dpf/transfermarkt/gateway-state")
    return preferred if _dir_exists_safe(preferred) else Path("/root/transfermarkt-runtime/gateway-state")


def _resolve_sofascore_gw_state(sub: str) -> Path:
    preferred = Path("/var/lib/dpf/sofascore") / sub
    return preferred if _dir_exists_safe(preferred) else Path("/root/sofascore-runtime") / sub


def _resolve_fotmob_logs(default: Path) -> Path:
    preferred = Path("/opt/fotmob/b6-runtime/logs")
    return preferred if _dir_exists_safe(preferred) else default


def _resolve_fbref_gw_state() -> Path:
    active = Path("/var/lib/dpf/data-platform/active")
    preferred = Path("/var/lib/dpf/data-platform/logs/fbref/proxy_filter")
    if _file_exists_safe(active) and _dir_exists_safe(preferred):
        return preferred
    return Path("/root/dpf-whoscored-merge/logs/fbref/proxy_filter")


PROXY_GATEWAYS: tuple[tuple[str, str, str, Path], ...] = (
    ("fbref", "FBref", "fbref_proxy_filter", _resolve_fbref_gw_state()),
    ("sofascore_refresh", "SofaScore refresh", "sofascore_gw_951", _resolve_sofascore_gw_state("gateway-state")),
    ("sofascore_history", "SofaScore history", "sofascore_gw_history", _resolve_sofascore_gw_state("gateway-state-history")),
    ("sofascore_players", "SofaScore players", "sofascore_gw_players", _resolve_sofascore_gw_state("gateway-state-players")),
    ("transfermarkt", "Transfermarkt", "transfermarkt_gw", _resolve_transfermarkt_gw_state()),
    ("clubelo", "ClubElo", "clubelo-gw-clubelo_proxy_filter-1", _resolve_clubelo_gw_state()),
)

CLEANUP_TASK_PREFIXES = (
    "release_",
    "propagate_",
    "finalize_",
    "notify_",
    "wait_before_",
)

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
SECRET_PATTERNS = (
    (re.compile(r"([a-z][a-z0-9+.-]*://[^/\s:@]+:)([^\s/]+)(@[^@\s/]+)", re.I), r"\1<REDACTED>\3"),
    (re.compile(r"(bot\d+:)([A-Za-z0-9_-]{15,})", re.I), r"\1<REDACTED>"),
    (re.compile(r"(\$2[aby]\$[0-9]{2}\$[./A-Za-z0-9]{40,})"), "<BCRYPT_REDACTED>"),
    (re.compile(r"((?:Bearer|Basic)\s+)([A-Za-z0-9._~+/=-]{8,})", re.I), r"\1<REDACTED>"),
    (
        re.compile(
            r"((?:token|password|passwd|secret|api[_-]?key|basic_auth)"
            r"\s*[:=]\s*['\"]?)([^'\"\s,;]{4,})",
            re.I,
        ),
        r"\1<REDACTED>",
    ),
    (
        re.compile(r"(authorization\s*[:=]\s*['\"]?(?:Bearer\s+|Basic\s+)?)([^'\"\s,;]{6,})", re.I),
        r"\1<REDACTED>",
    ),
)

LEVEL_META = {
    "green": {"emoji": "🟢", "badge": "ОК"},
    "yellow": {"emoji": "🟡", "badge": "Внимание"},
    "pause": {"emoji": "🟡", "badge": "Пауза"},
    "red": {"emoji": "🔴", "badge": "Ошибка"},
}


def redact_secrets(text: str) -> str:
    if not text:
        return ""
    cleaned = ANSI_RE.sub("", text)
    for pattern, repl in SECRET_PATTERNS:
        cleaned = pattern.sub(repl, cleaned)
    return cleaned


def fmt_msk(dt: datetime | None) -> str:
    if dt is None:
        return "—"
    return dt.astimezone(MSK).strftime("%d.%m %H:%M МСК")


def parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    val = raw.strip()
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def run_cmd(args: list[str], timeout: int = 20) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout,
            errors="replace",
        )
        return proc.returncode, proc.stdout.strip(), proc.stderr.strip()
    except subprocess.TimeoutExpired:
        return 124, "", f"timeout after {timeout}s"
    except OSError as exc:
        return 127, "", str(exc)


def psql_rows(container: str, sql: str, timeout: int = 15) -> list[list[str]] | None:
    rc, out, _ = run_cmd(
        ["docker", "exec", container, "psql", "-U", "airflow", "-d", "airflow", "-tAF", "\t", "-c", sql],
        timeout=timeout,
    )
    if rc != 0:
        return None
    rows: list[list[str]] = []
    for line in out.splitlines():
        if line.strip():
            rows.append(line.split("\t"))
    return rows


def inspect_containers(names: tuple[str, ...] | list[str]) -> dict[str, dict[str, Any]]:
    if not names:
        return {}
    rc_ps, ps_out, _ = run_cmd(["docker", "ps", "-a", "--format", "{{.Names}}"], timeout=10)
    existing = set(ps_out.splitlines()) if rc_ps == 0 else set(names)
    present = [n for n in names if n in existing]

    result: dict[str, dict[str, Any]] = {}
    if present:
        rc, out, _ = run_cmd(["docker", "inspect", *present], timeout=20)
        try:
            items = json.loads(out) if out else []
        except ValueError:
            items = []
        for obj in items:
            cname = str(obj.get("Name") or "").lstrip("/")
            if not cname:
                continue
            state_obj = obj.get("State") or {}
            health_obj = state_obj.get("Health") or {}
            host_cfg = obj.get("HostConfig") or {}
            restarts = int(obj.get("RestartCount") or 0)
            mem_limit = int(host_cfg.get("Memory") or 0)
            cid = str(obj.get("Id") or "")
            oom_kills = 0
            anon_gib = 0.0
            base = Path(f"/sys/fs/cgroup/system.slice/docker-{cid}.scope")
            try:
                if (base / "memory.stat").exists():
                    m = re.search(r"^anon (\d+)", (base / "memory.stat").read_text(), re.M)
                    if m:
                        anon_gib = int(m.group(1)) / (1024**3)
                if (base / "memory.events").exists():
                    m = re.search(r"^oom_kill (\d+)", (base / "memory.events").read_text(), re.M)
                    if m:
                        oom_kills = int(m.group(1))
            except OSError:
                pass
            result[cname] = {
                "status": str(state_obj.get("Status") or "unknown"),
                "health": str(health_obj.get("Status") or "none"),
                "restarts": restarts,
                "mem_limit_gib": mem_limit / (1024**3) if mem_limit > 0 else 0.0,
                "anon_gib": anon_gib,
                "oom_kills": oom_kills,
                "oom_killed_flag": bool(state_obj.get("OOMKilled")),
            }
    for name in names:
        if name not in result:
            result[name] = {
                "status": "missing",
                "health": "missing",
                "restarts": 0,
                "mem_limit_gib": 0.0,
                "anon_gib": 0.0,
                "oom_kills": 0,
                "oom_killed_flag": False,
            }
    return result


def container_bad(info: dict[str, Any]) -> bool:
    return info["status"] != "running" or info["health"] in ("unhealthy", "missing")


def resolve_sofascore_logs() -> Path:
    env_file = Path("/etc/data-platform/sofascore.env")
    if env_file.exists():
        try:
            for line in env_file.read_text(errors="replace").splitlines():
                if line.startswith("SOFASCORE_RELEASE_ROOT="):
                    root = line.split("=", 1)[1].strip().strip("'\"")
                    if root:
                        return Path(root) / "logs"
        except OSError:
            pass
    return Path("/opt/sofascore/releases/current/logs")


def find_task_log_file(
    log_root: Path,
    dag_id: str,
    run_id: str,
    task_id: str,
    map_index: int,
    try_number: int,
) -> Path | None:
    task_dir = log_root / f"dag_id={dag_id}" / f"run_id={run_id}" / f"task_id={task_id}"
    if map_index is not None and map_index >= 0:
        task_dir = task_dir / f"map_index={map_index}"
    if not task_dir.is_dir():
        return None
    for candidate_try in (try_number, max(1, try_number - 1)):
        candidate = task_dir / f"attempt={candidate_try}.log"
        if candidate.is_file():
            return candidate
    attempts = sorted(
        task_dir.glob("attempt=*.log"),
        key=lambda p: p.stat().st_mtime if p.exists() else 0,
        reverse=True,
    )
    return attempts[0] if attempts else None


def extract_log_snippet(log_path: Path | None, max_chars: int = 1400) -> tuple[str, str]:
    """Возвращает (короткая_причина_1_строка, хвост_ошибки_для_копирования)."""
    if log_path is None or not log_path.is_file():
        return "", ""
    try:
        size = log_path.stat().st_size
        with log_path.open("rb") as fh:
            if size > 65536:
                fh.seek(size - 65536)
            raw = fh.read().decode("utf-8", errors="replace")
    except OSError as exc:
        return f"Не удалось прочитать лог: {exc}", ""

    cleaned = redact_secrets(raw)
    lines = [ln.rstrip() for ln in cleaned.splitlines() if ln.strip()]
    if not lines:
        return "", ""

    noise_markers = (
        "Marking task as FAILED",
        "Task exited with return code",
        "0 downstream tasks scheduled",
        "::endgroup::",
        "Bash command failed. The command returned a non-zero exit code",
        "Command exited with return code",
    )
    generic_wrappers = (
        "live runner failed with exit code",
        "Traceback (most recent call last):",
        "Task failed with exception",
    )
    key_re = re.compile(
        r"(AirflowException:|Exception:|Error:|ERROR -|CRITICAL -|SIGTERM|dagrun_timeout|"
        r"rules_fired|violations|status=failed|did not fail on transport|abort result|dq|failed)",
        re.I,
    )

    def strip_af_prefix(s: str) -> str:
        return re.sub(r"^\[[^\]]+\]\s*\{[^}]+\}\s*(?:ERROR|INFO|WARNING)\s*-\s*", "", s).strip()

    one_liner = ""
    fallback_liner = ""
    for ln in reversed(lines):
        if any(m in ln for m in noise_markers):
            continue
        s = ln.lstrip()
        if s.startswith(("File ", "^", "return ", "raise ", "result = ", "TaskInstance.")):
            continue
        if key_re.search(ln):
            cand = strip_af_prefix(ln)
            if any(g in cand for g in generic_wrappers):
                if not fallback_liner:
                    fallback_liner = cand
                continue
            one_liner = cand
            break
    if not one_liner:
        one_liner = fallback_liner
    if not one_liner:
        for ln in reversed(lines):
            if not any(m in ln for m in noise_markers):
                one_liner = strip_af_prefix(ln)
                break

    # Убираем пустые рамки Python-стека Airflow и обрезаем сверхдлинные JSON-строки
    filtered_tail = []
    for ln in lines[-60:]:
        if ln.endswith("::endgroup::") or "/site-packages/airflow/" in ln:
            continue
        if re.fullmatch(r"\s*\^+\s*", ln) or ln.startswith("    return ") or ln.startswith("    result = "):
            continue
        filtered_tail.append(ln if len(ln) <= 380 else ln[:380] + " …")
    snippet = "\n".join(filtered_tail[-16:])
    if len(snippet) > max_chars:
        snippet = "…\n" + snippet[-max_chars:]
    return one_liner[:220], snippet


def sql_lit(val: str) -> str:
    return "'" + str(val).replace("'", "''") + "'"


def pick_root_failed_task(metadb: str, dag_id: str, run_id: str) -> dict[str, Any] | None:
    sql = (
        "SELECT task_id, coalesce(map_index, -1), coalesce(try_number, 1), state "
        "FROM task_instance "
        f"WHERE dag_id = {sql_lit(dag_id)} AND run_id = {sql_lit(run_id)} "
        "AND state IN ('failed', 'upstream_failed') "
        "ORDER BY CASE WHEN state = 'failed' THEN 0 ELSE 1 END, "
        "start_date ASC NULLS LAST, end_date ASC NULLS LAST, map_index ASC "
        "LIMIT 15;"
    )
    rows = psql_rows(metadb, sql)
    if not rows:
        return None
    parsed = []
    for r in rows:
        if len(r) < 4:
            continue
        tid = r[0]
        try:
            midx = int(r[1])
        except ValueError:
            midx = -1
        try:
            tnum = int(r[2])
        except ValueError:
            tnum = 1
        parsed.append({"task_id": tid, "map_index": midx, "try_number": tnum, "state": r[3]})
    if not parsed:
        return None
    non_cleanup_failed = [
        t
        for t in parsed
        if t["state"] == "failed" and not t["task_id"].startswith(CLEANUP_TASK_PREFIXES)
    ]
    if non_cleanup_failed:
        return non_cleanup_failed[0]
    failed_any = [t for t in parsed if t["state"] == "failed"]
    return failed_any[0] if failed_any else parsed[0]


def fetch_dag_overview(
    metadb: str,
    dag_ids: tuple[str, ...],
    green_lie_task_filter: tuple[str, ...] | None = None,
) -> dict[str, dict[str, Any]] | None:
    if not dag_ids:
        return {}
    quoted = ",".join(sql_lit(d) for d in dag_ids)
    p_rows = psql_rows(metadb, f"SELECT dag_id, is_paused FROM dag WHERE dag_id IN ({quoted});")
    if p_rows is None:
        return None
    info: dict[str, dict[str, Any]] = {
        d: {"exists": False, "paused": None, "running": None, "last_done": None, "green_lie": False}
        for d in dag_ids
    }
    for r in p_rows:
        if len(r) >= 2 and r[0] in info:
            info[r[0]]["exists"] = True
            info[r[0]]["paused"] = r[1] == "t"

    r_sql = (
        "SELECT dag_id, state, run_id, s_utc, e_utc FROM ("
        "  SELECT dag_id, state, run_id, "
        "    to_char(start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS s_utc, "
        "    coalesce(to_char(end_date AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), '') AS e_utc, "
        "    row_number() OVER (PARTITION BY dag_id ORDER BY start_date DESC) AS rn "
        "  FROM dag_run "
        f" WHERE dag_id IN ({quoted}) AND start_date <= now() + interval '5 minutes'"
        ") sub WHERE rn <= 6 ORDER BY dag_id, rn;"
    )
    r_rows = psql_rows(metadb, r_sql) or []
    for r in r_rows:
        if len(r) < 5 or r[0] not in info:
            continue
        d = r[0]
        state, run_id, s_utc, e_utc = r[1], r[2], r[3], r[4]
        rec = {
            "state": state,
            "run_id": run_id,
            "start": parse_iso_utc(s_utc),
            "end": parse_iso_utc(e_utc),
        }
        if state == "running" and info[d]["running"] is None:
            info[d]["running"] = rec
        elif state in ("success", "failed") and info[d]["last_done"] is None:
            info[d]["last_done"] = rec

    for d, meta in info.items():
        done = meta["last_done"]
        if done and done["state"] == "success":
            tf = ""
            if green_lie_task_filter:
                t_quoted = ",".join(sql_lit(t) for t in green_lie_task_filter)
                tf = f"AND task_id IN ({t_quoted}) "
            gl_rows = psql_rows(
                metadb,
                "SELECT count(*) FROM task_instance "
                f"WHERE dag_id={sql_lit(d)} AND run_id={sql_lit(done['run_id'])} "
                f"{tf}AND state IN ('failed','upstream_failed');",
            )
            if gl_rows and gl_rows[0] and int(gl_rows[0][0] or "0") > 0:
                meta["green_lie"] = True
    return info


def build_dag_error_copy(
    site_title: str,
    now: datetime,
    metadb: str,
    log_root: Path,
    dag_id: str,
    run_rec: dict[str, Any],
    extra_note: str = "",
) -> tuple[str, str]:
    run_id = run_rec["run_id"]
    failed_ti = pick_root_failed_task(metadb, dag_id, run_id)
    log_path = None
    task_label = "не определена (таймаут DAG или внешняя остановка)"
    if failed_ti:
        midx = failed_ti["map_index"]
        m_suffix = f" [map_index={midx}]" if midx >= 0 else ""
        task_label = f"{failed_ti['task_id']}{m_suffix} (попытка {failed_ti['try_number']}, {failed_ti['state']})"
        log_path = find_task_log_file(
            log_root,
            dag_id,
            run_id,
            failed_ti["task_id"],
            midx,
            failed_ti["try_number"],
        )
    one_liner, snippet = extract_log_snippet(log_path)
    if not one_liner:
        one_liner = extra_note or f"Прогон {dag_id} завершился со статусом {run_rec['state']}"

    lines = [
        f"[{site_title}] Проблема на {fmt_msk(now)}",
        f"Контур: {metadb} · DAG: {dag_id}",
        f"Прогон: {run_id} ({fmt_msk(run_rec.get('start'))} → {fmt_msk(run_rec.get('end'))})",
        f"Задача: {task_label}",
    ]
    if log_path:
        lines.append(f"Лог: {log_path}")
    if extra_note:
        lines.append(f"Контекст: {extra_note}")
    lines.append("Причина:")
    lines.append(snippet or one_liner)
    return redact_secrets(one_liner), redact_secrets("\n".join(lines))


def collect_storage_hygiene_signals(
    now: datetime,
    backup_dir: Path = Path("/root/backups/platform"),
    fetch_maint_runs: Any = None,
) -> tuple[list[str], list[str], list[str]]:
    """Collect backup, DR drill, and Iceberg maintenance DAG hygiene signals."""
    red: list[str] = []
    yellow: list[str] = []
    meta: list[str] = []

    # 1. Full platform backup (last.json)
    last_path = backup_dir / "last.json"
    try:
        bdata = json.loads(last_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        bdata = None

    if not isinstance(bdata, dict):
        yellow.append("Нет отчёта полного бэкапа платформы")
        meta.append("Бэкап: нет данных")
    else:
        b_rc = bdata.get("rc")
        b_date = str(bdata.get("date") or "?")
        finished_dt = parse_iso_utc(bdata.get("finished_at"))
        offsite_st = str((bdata.get("offsite_sync") or {}).get("status") or "")
        if b_rc != 0:
            red.append(f"Сбой полного бэкапа платформы (rc={b_rc})")
            meta.append("Бэкап: сбой")
        elif finished_dt is None or (now - finished_dt) > timedelta(hours=30):
            red.append("Полный бэкап платформы устарел (>30ч)")
            meta.append("Бэкап: устарел")
        else:
            if offsite_st == "failed":
                yellow.append("Сбой внешней отправки бэкапа")
            mode = "offsite" if offsite_st == "ok" else "локально"
            meta.append(f"Бэкап: ОК ({b_date}, {mode})")

    # 2. Isolated restore drill (restore_drill_last.json)
    drill_path = backup_dir / "restore_drill_last.json"
    try:
        ddata = json.loads(drill_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        ddata = None

    if not isinstance(ddata, dict):
        yellow.append("Нет отчёта проверки восстановления (DR)")
        meta.append("DR-тест: нет")
    else:
        d_rc = ddata.get("rc")
        d_date = str(ddata.get("date") or "?")
        d_finished = parse_iso_utc(ddata.get("finished_at"))
        if d_rc != 0:
            red.append("Сбой проверки восстановления бэкапа (DR)")
            meta.append("DR-тест: сбой")
        elif d_finished is None or (now - d_finished) > timedelta(days=9):
            yellow.append("Проверка восстановления старше 9 дн.")
            meta.append("DR-тест: устарел")
        else:
            meta.append(f"DR-тест: ОК ({d_date})")

    # 3. Iceberg maintenance DAGs (latest run state in main Airflow metadb)
    if fetch_maint_runs is None:
        def _default_fetch() -> list[list[str]] | None:
            return psql_rows(
                "postgres",
                "SELECT DISTINCT ON (dag_id) dag_id, state "
                "FROM dag_run "
                "WHERE dag_id IN ('dag_iceberg_maintenance_daily', 'dag_iceberg_maintenance') "
                "ORDER BY dag_id, start_date DESC NULLS LAST;",
            )
        fetch_maint_runs = _default_fetch

    maint_rows = fetch_maint_runs()
    if maint_rows is not None:
        states = {r[0]: r[1] for r in maint_rows if len(r) >= 2}
        daily_st = states.get("dag_iceberg_maintenance_daily")
        weekly_st = states.get("dag_iceberg_maintenance")
        maint_bad = False
        if daily_st == "failed":
            yellow.append("Последний dag_iceberg_maintenance_daily упал")
            maint_bad = True
        if weekly_st == "failed":
            yellow.append("Последний еженедельный dag_iceberg_maintenance упал")
            maint_bad = True
        meta.append("Iceberg уборка: сбой" if maint_bad else "Iceberg уборка: ОК")

    return red, yellow, meta


def collect_server_card(now: datetime, all_containers: dict[str, dict[str, Any]]) -> dict[str, Any]:
    mem: dict[str, int] = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, _, v = line.partition(":")
            parts = v.split()
            if parts and parts[0].isdigit():
                mem[k] = int(parts[0])
    except OSError:
        pass
    avail_gib = mem.get("MemAvailable", 0) / (1024 * 1024)
    total_gib = mem.get("MemTotal", 0) / (1024 * 1024)
    swap_total_gib = mem.get("SwapTotal", 0) / (1024 * 1024)
    swap_free_gib = mem.get("SwapFree", 0) / (1024 * 1024)
    swap_used_gib = max(0.0, swap_total_gib - swap_free_gib)

    load_1m = 0.0
    try:
        load_1m = float(Path("/proc/loadavg").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        pass

    disk_usage = shutil.disk_usage("/")
    disk_free_gib = disk_usage.free / (1024**3)
    disk_used_pct = (disk_usage.used / disk_usage.total * 100.0) if disk_usage.total else 0.0

    bad_containers: list[str] = []
    for name in (*CORE_CONTAINERS, *SCHEDULER_CONTAINERS):
        cinfo = all_containers.get(name)
        if not cinfo or container_bad(cinfo):
            st = f"{cinfo['status']}/{cinfo['health']}" if cinfo else "missing"
            bad_containers.append(f"{name} ({st})")

    # Ядро: OOM за последние 24 часа
    oom_recent_2h: list[str] = []
    oom_24h: list[str] = []
    rc, j_out, _ = run_cmd(
        ["journalctl", "-k", "--since", "24 hours ago", "--no-pager", "-o", "short-iso"],
        timeout=15,
    )
    if rc == 0 and j_out:
        for ln in j_out.splitlines():
            if "Killed process" in ln and "out of memory" in ln.lower():
                oom_24h.append(ln.strip())
                ts_token = ln.split()[0] if ln.split() else ""
                dt = parse_iso_utc(ts_token)
                if dt and (now - dt) <= timedelta(hours=2):
                    oom_recent_2h.append(ln.strip())

    # Потерянные аренды прокси за 1 час
    proxy_uncertain: list[str] = []
    for pcont in PROXY_CONTAINERS:
        cinfo = all_containers.get(pcont)
        if not cinfo or cinfo["status"] != "running":
            continue
        rc_p, p_out, p_err = run_cmd(["docker", "logs", "--since", "1h", pcont], timeout=12)
        combined = f"{p_out}\n{p_err}"
        cnt = combined.count("accounting is uncertain")
        if cnt > 0:
            proxy_uncertain.append(f"{pcont}={cnt}")

    problems_red: list[str] = []
    problems_yellow: list[str] = []

    if bad_containers:
        problems_red.append("Нездоровые контейнеры: " + ", ".join(bad_containers))
    if avail_gib < 3.0 and total_gib > 0:
        problems_red.append(f"Критически мало RAM: свободно {avail_gib:.1f} из {total_gib:.0f} ГБ")
    elif avail_gib < 7.0 and total_gib > 0:
        problems_yellow.append(f"Мало свободной RAM: {avail_gib:.1f} из {total_gib:.0f} ГБ")

    if disk_free_gib < 50.0 or disk_used_pct > 92.0:
        problems_red.append(f"Мало места на диске /: свободно {disk_free_gib:.0f} ГБ ({disk_used_pct:.0f}% занято)")
    elif disk_used_pct > 85.0:
        problems_yellow.append(f"Диск / заполнен на {disk_used_pct:.0f}% ({disk_free_gib:.0f} ГБ свободно)")

    if oom_recent_2h:
        problems_red.append(f"OOM-убийство процесса за последние 2 ч ({len(oom_recent_2h)} шт.)")
    elif oom_24h:
        problems_yellow.append(f"Были cgroup/kernel OOM за 24 ч ({len(oom_24h)} шт., контейнеры в строю)")

    if load_1m > 34.0:
        problems_yellow.append(f"Высокая нагрузка CPU: load={load_1m:.1f} (16 ядер)")
    if proxy_uncertain:
        problems_yellow.append("Потеря учёта прокси за 1 ч: " + ", ".join(proxy_uncertain))

    st_red, st_yellow, st_meta = collect_storage_hygiene_signals(now)
    problems_red.extend(st_red)
    problems_yellow.extend(st_yellow)

    if problems_red:
        level = "red"
    elif problems_yellow:
        level = "yellow"
    else:
        level = "green"

    summary = (
        f"RAM свободно {avail_gib:.1f}/{total_gib:.0f} ГБ · Swap {swap_used_gib:.1f}/{swap_total_gib:.0f} ГБ · "
        f"CPU load {load_1m:.1f} · Диск свободно {disk_free_gib:.0f} ГБ ({100 - disk_used_pct:.0f}%)."
    )
    trino_info = all_containers.get("trino", {})
    s3_info = all_containers.get("seaweedfs-s3", {})
    meta = [
        f"Контейнеры ядра: {len(CORE_CONTAINERS) - len([c for c in bad_containers if c.split()[0] in CORE_CONTAINERS])}/{len(CORE_CONTAINERS)} ОК",
        f"Trino RAM: {trino_info.get('anon_gib', 0):.1f}/{trino_info.get('mem_limit_gib', 0):.0f} ГБ",
        f"S3 RAM: {s3_info.get('anon_gib', 0):.1f}/{s3_info.get('mem_limit_gib', 0):.0f} ГБ",
        f"OOM за 24ч: {len(oom_24h)}",
        *st_meta,
    ]

    all_issues = problems_red + problems_yellow
    error_preview = " · ".join(all_issues)[:220] if all_issues else ""
    error_copy = ""
    if all_issues:
        lines = [
            f"[Сервер] Диагностика на {fmt_msk(now)}",
            f"Хост: {socket.gethostname()} · {summary}",
            "Замечания:",
            *[f"- {p}" for p in all_issues],
        ]
        if oom_24h:
            lines.append("Последние записи ядра OOM:")
            lines.extend(oom_24h[-5:])
        error_copy = redact_secrets("\n".join(lines))

    return {
        "id": "server",
        "kind": "server",
        "title": "Сервер и хранилище",
        "level": level,
        "summary": summary,
        "meta": meta,
        "error_preview": error_preview,
        "error_copy": error_copy,
    }


def evaluate_standard_site(
    *,
    site_id: str,
    title: str,
    now: datetime,
    metadb: str,
    log_root: Path,
    primary_dag: str,
    secondary_dags: tuple[str, ...] = (),
    required_containers: tuple[str, ...] = (),
    all_containers: dict[str, dict[str, Any]],
    stale_hours: float = 30.0,
    pause_reason_fn=None,
    extra_meta_fn=None,
    green_lie_task_filter: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    if site_id == "fotmob":
        log_root = _resolve_fotmob_logs(log_root)
    bad_conts = []
    for cname in required_containers:
        cinfo = all_containers.get(cname)
        if not cinfo or container_bad(cinfo):
            st = f"{cinfo['status']}/{cinfo['health']}" if cinfo else "missing"
            bad_conts.append(f"{cname} ({st})")

    dags = fetch_dag_overview(metadb, (primary_dag, *secondary_dags), green_lie_task_filter=green_lie_task_filter)
    extra_meta, extra_warn, extra_red = ([], "", "")
    if extra_meta_fn:
        extra_meta, extra_warn, extra_red = extra_meta_fn()

    if bad_conts or dags is None:
        reason = (
            "Недоступны контейнеры: " + ", ".join(bad_conts)
            if bad_conts
            else f"Метабаза {metadb} не ответила"
        )
        copy_txt = redact_secrets(
            f"[{title}] Ошибка инфраструктуры на {fmt_msk(now)}\n"
            f"Контур: {metadb}\nПричина: {reason}"
        )
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "red",
            "summary": reason,
            "meta": extra_meta,
            "error_preview": reason,
            "error_copy": copy_txt,
        }

    p = dags[primary_dag]
    running = p["running"]
    done = p["last_done"]

    # 1) Намеренная пауза основного DAG
    if p["paused"]:
        pause_note = pause_reason_fn() if pause_reason_fn else f"Основной DAG {primary_dag} поставлен на паузу."
        last_str = f"Последний прогон: {fmt_msk(done['end'] or done['start'])} ({done['state']})." if done else ""
        summary = f"{pause_note} {last_str}".strip()
        copy_txt = redact_secrets(
            f"[{title}] На паузе ({fmt_msk(now)})\n"
            f"Контур: {metadb} · DAG: {primary_dag} (is_paused=true)\n"
            f"Статус: {summary}"
        )
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "pause",
            "summary": summary,
            "meta": [f"DAG: {primary_dag} (пауза)", *extra_meta],
            "error_preview": pause_note,
            "error_copy": copy_txt,
        }

    meta = []
    if running:
        meta.append(f"Идёт с {fmt_msk(running['start'])}")
    if done:
        meta.append(f"Прошлый: {done['state']} ({fmt_msk(done['end'] or done['start'])})")
    meta.extend(extra_meta)

    # 2) Проверка падения основного DAG или «зелёное врёт»
    if done and (done["state"] == "failed" or p["green_lie"]):
        note = "Статус success, но внутри есть упавшие задачи («зелёное врёт»)" if p["green_lie"] else ""
        if running:
            note = (note + "; " if note else "") + f"сейчас уже идёт новый прогон с {fmt_msk(running['start'])}"
        one_liner, copy_txt = build_dag_error_copy(title, now, metadb, log_root, primary_dag, done, extra_note=note)
        run_note = f" Сейчас идёт новый сбор (с {fmt_msk(running['start'])})." if running else ""
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "red",
            "summary": f"Последний завершённый сбор упал ({fmt_msk(done['end'] or done['start'])}).{run_note}",
            "meta": meta,
            "error_preview": one_liner,
            "error_copy": copy_txt,
        }

    # 3) Простой основного DAG
    last_activity = (running and running["start"]) or (done and (done["end"] or done["start"]))
    if last_activity is None or (now - last_activity) > timedelta(hours=stale_hours):
        age_h = f"{(now - last_activity).total_seconds() / 3600:.1f} ч" if last_activity else "нет запусков"
        reason = f"Нет свежих прогонов {primary_dag} ({age_h}, порог {stale_hours:.0f} ч)"
        copy_txt = redact_secrets(
            f"[{title}] Простой сбора на {fmt_msk(now)}\n"
            f"Контур: {metadb} · DAG: {primary_dag}\nПричина: {reason}"
        )
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "red",
            "summary": reason,
            "meta": meta,
            "error_preview": reason,
            "error_copy": copy_txt,
        }

    if extra_red:
        copy_txt = redact_secrets(f"[{title}] Ошибка на {fmt_msk(now)}\nКонтур: {metadb}\nПричина: {extra_red}")
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "red",
            "summary": extra_red,
            "meta": meta,
            "error_preview": extra_red,
            "error_copy": copy_txt,
        }

    # 4) Проверка активных вспомогательных DAG (если не на паузе)
    for sdag in secondary_dags:
        sinfo = dags.get(sdag)
        if not sinfo or not sinfo["exists"]:
            continue
        sdone = sinfo["last_done"]
        srun = sinfo["running"]
        # Показываем сбой вторичного DAG, только если он включён ИЛИ его прогон ещё дорабатывает
        if (not sinfo["paused"] or srun) and sdone and sdone["state"] == "failed":
            one_liner, copy_txt = build_dag_error_copy(
                title,
                now,
                metadb,
                log_root,
                sdag,
                sdone,
                extra_note=f"Основной сбор {primary_dag} зелёный; сбой во вспомогательном {sdag}",
            )
            return {
                "id": site_id,
                "kind": "site",
                "title": title,
                "level": "yellow",
                "summary": f"Основной сбор ОК, но вспомогательный {sdag} завершился с ошибкой.",
                "meta": meta,
                "error_preview": one_liner,
                "error_copy": copy_txt,
            }

    if extra_warn:
        copy_txt = redact_secrets(f"[{title}] Внимание на {fmt_msk(now)}\nКонтур: {metadb}\nДетали: {extra_warn}")
        return {
            "id": site_id,
            "kind": "site",
            "title": title,
            "level": "yellow",
            "summary": extra_warn,
            "meta": meta,
            "error_preview": extra_warn,
            "error_copy": copy_txt,
        }

    state_txt = (
        f"Идёт сбор с {fmt_msk(running['start'])}, прошлый успешен ({fmt_msk(done['end'])})."
        if running and done
        else f"Сбор по расписанию успешен ({fmt_msk(done['end'] or done['start'])})."
        if done
        else f"Идёт первый сбор с {fmt_msk(running['start'])}."
    )
    return {
        "id": site_id,
        "kind": "site",
        "title": title,
        "level": "green",
        "summary": state_txt,
        "meta": meta,
        "error_preview": "",
        "error_copy": "",
    }


def _sofascore_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    hc_new = Path("/var/lib/dpf/sofascore/all-men/history-controller.json")
    hc = hc_new if _file_exists_safe(hc_new) else Path("/root/sofascore-runtime/all-men/history-controller.json")
    if _file_exists_safe(hc):
        try:
            data = json.loads(hc.read_text(errors="replace"))
            completed = len(data.get("completed_scopes") or data.get("completed") or [])
            if completed:
                meta.append(f"История: {completed} скоупов")
        except (OSError, ValueError, TypeError):
            pass
    st_rep = Path("/var/lib/sofascore-standings-report/latest.txt")
    if st_rep.is_file():
        try:
            first = next((ln.strip() for ln in st_rep.read_text(errors="replace").splitlines() if "%" in ln), "")
            if first:
                meta.append(first[:55])
        except OSError:
            pass
    return meta, "", ""


def _fotmob_extra(now: datetime) -> tuple[list[str], str, str]:
    meta: list[str] = []
    warn = ""
    line_file = Path("/root/watchdog/fotmob_meter/line.txt")
    if line_file.is_file():
        try:
            txt = line_file.read_text(errors="replace").strip()
            m_day = re.search(r"day=(\S+)", txt)
            m_ver = re.search(r"verdict=(\S+)", txt)
            if m_day and m_ver:
                meta.append(f"Trino meter {m_day.group(1)}: {m_ver.group(1)}")
                if m_ver.group(1) not in ("PASS", "OK"):
                    warn = f"Измеритель нагрузки FotMob ({m_day.group(1)}): {m_ver.group(1)}"
        except OSError:
            pass
    bdir = Path("/root/backups/fotmob")
    if bdir.is_dir():
        dumps = sorted(bdir.glob("metadb-*.dump"), key=lambda p: p.stat().st_mtime, reverse=True)
        if dumps:
            age_h = (now.timestamp() - dumps[0].stat().st_mtime) / 3600.0
            meta.append(f"Бэкап: {age_h:.0f}ч назад")
            if age_h > 30 and not warn:
                warn = f"Бэкап метабазы FotMob старше нормы ({age_h:.0f} ч)"
    return meta, warn, ""


def _whoscored_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    rc, out, _ = run_cmd(
        ["docker", "exec", "whoscored_flaresolverr", "df", "-h", "/tmp"],
        timeout=8,
    )
    if rc == 0 and out:
        lines = out.splitlines()
        if len(lines) >= 2:
            parts = lines[-1].split()
            if len(parts) >= 5:
                meta.append(f"FlareSolverr /tmp: {parts[4]}")
    return meta, "", ""


def _fbref_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    for sm in (
        Path("/var/lib/dpf/fbref/history-backfill/status.md"),
        Path("/root/fbref_history_backfill/status.md"),
    ):
        if sm.is_file():
            try:
                txt = sm.read_text(errors="replace")
                drains = re.findall(r"drain_left=(\d+)", txt)
                if drains:
                    meta.append(f"Очередь drain: {drains[-1]}")
            except OSError:
                pass
            break
    return meta, "", ""


def _espn_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    rc, out, _ = run_cmd(
        ["docker", "exec", "espn-live-airflow-scheduler-1", "ps", "-eo", "pid,etimes,args"],
        timeout=10,
    )
    if rc == 0 and out:
        for ln in out.splitlines():
            if "reparse_raw.py" in ln:
                parts = ln.strip().split(None, 2)
                if len(parts) >= 2 and parts[1].isdigit():
                    hrs = int(parts[1]) / 3600.0
                    meta.append(f"Replay r7 идёт ({hrs:.0f}ч)")
                break
    if Path("/var/lib/dpf/espn/state/off").exists() or Path("/root/espn-deploy/state/off").exists():
        meta.append("Автодоставка: hold (r7)")
    if _read_runtime_needs_owner("espn"):
        meta.append("Автодоставка: NEEDS_OWNER")
    return meta, "", ""


def _transfermarkt_pause_reason() -> str:
    # Проверяем живую волну карьер или паузу расписания
    rc, out, _ = run_cmd(["pgrep", "-af", "run_wave1_careers|run_transfermarkt"], timeout=8)
    if rc == 0 and out.strip():
        return "Расписание DAG на паузе: идёт пакетный сбор Первой волны (Wave 1.3 карьеры)."
    return "Расписание DAG на штатной паузе на время закрытия Первой волны (Топ-5 + РПЛ)."


def _transfermarkt_extra() -> tuple[list[str], str, str]:
    meta: list[str] = ["Шлюз: transfermarkt_gw"]
    handoff = Path("/root/handoffs/transfermarkt-latest.md")
    if handoff.is_file():
        try:
            head = handoff.read_text(errors="replace")[:700]
            m = re.search(r"(\d[\d\s]*/\d[\d\s]*\s*игроков\s*=\s*[\d,]+%)", head)
            if m:
                meta.append("Карьеры: " + " ".join(m.group(1).split()))
        except OSError:
            pass
    return meta, "", ""


def _clubelo_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    warn = ""
    red = ""
    daily_dir = Path("/root/watchdog/clubelo_trino_meter/daily")
    if daily_dir.is_dir():
        files = sorted(daily_dir.glob("*.json"))
        if files:
            try:
                latest = files[-1]
                data = json.loads(latest.read_text(errors="replace"))
                verdict = str(data.get("verdict") or "?")
                cov = data.get("covered_minutes")
                day_name = latest.stem
                meta.append(f"Trino {day_name}: {verdict}" + (f" ({cov}/1440)" if cov is not None else ""))
                if verdict == "FAIL":
                    red = f"Суточный измеритель Trino ClubElo ({day_name}): FAIL"
                elif verdict not in ("PASS", "OK"):
                    warn = f"Суточный измеритель Trino ClubElo ({day_name}): {verdict}"
            except (OSError, ValueError, TypeError):
                pass
    return meta, warn, red


def _understat_pause_reason() -> str:
    receipt_path = Path(
        os.environ.get("UNDERSTAT_MAINTENANCE_RECEIPT")
        or "/var/lib/dpf/watchdog/understat-2278-api-receipt.json"
    )
    if receipt_path.exists():
        return "На паузе (#2278): сам сайт understat.com на техобслуживании («We will come back soon»)."
    return "На паузе: сбор остановлен до восстановления ответа API understat.com (#2278)."


def _understat_extra() -> tuple[list[str], str, str]:
    meta: list[str] = []
    if Path("/root/watchdog/state/understat-auto-deliver.off").exists():
        meta.append("Автодоставка: OFF (#2278)")
    return meta, "", ""


def parse_handoff_meta(path: Path) -> dict[str, str]:
    """Parse optional `<!-- handoff-meta ... -->` header from a handoff file."""
    try:
        head = path.read_text(encoding="utf-8", errors="replace")[:2048]
    except OSError:
        return {}
    m = re.search(r"<!--\s*handoff-meta\s*\n(.*?)-->", head, flags=re.S)
    if not m:
        return {}
    out: dict[str, str] = {}
    for line in m.group(1).splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        key = k.strip()
        val = v.strip().strip('"').strip("'")
        if key:
            out[key] = val
    return out


def _read_env_value(env_path: Path, key: str) -> str:
    try:
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            if k.strip() == key:
                return v.strip().strip('"').strip("'")
    except OSError:
        pass
    return ""


def resolve_source_prod_sha(site_id: str, meta: dict[str, str]) -> str:
    """Resolve currently deployed SHA from local runtime state (0 Trino queries)."""
    try:
        if site_id == "espn":
            for p in (
                Path("/var/lib/dpf/espn/state/accepted"),
                Path("/root/espn-deploy/state/accepted"),
            ):
                if p.is_file():
                    val = p.read_text(encoding="utf-8", errors="replace").strip()
                    if val:
                        return val[:8]
        elif site_id == "fotmob":
            fm_new = Path("/opt/fotmob/b6-runtime")
            fm_root = fm_new if _dir_exists_safe(fm_new) else Path("/root/dpf-fotmob-930-runtime")
            rc, out, _ = run_cmd(["git", "-C", str(fm_root), "--no-optional-locks", "rev-parse", "--short=8", "HEAD"], timeout=5)
            if rc == 0 and out.strip():
                return out.strip()[:8]
        elif site_id == "whoscored":
            for ws_src in (Path("/opt/whoscored/src"), Path("/root/whoscored-1017-runtime/src")):
                if ws_src.is_dir():
                    rc, out, _ = run_cmd(["git", "-C", str(ws_src), "--no-optional-locks", "rev-parse", "--short=8", "HEAD"], timeout=5)
                    if rc == 0 and out.strip():
                        return out.strip()[:8]
        elif site_id == "sofascore":
            root = _read_env_value(Path("/etc/data-platform/sofascore.env"), "SOFASCORE_RELEASE_ROOT")
            m = re.search(r"release-([0-9a-fA-F]{7,40})", root)
            if m:
                return m.group(1)[:8]
        elif site_id == "transfermarkt":
            root = _read_env_value(Path("/etc/data-platform/transfermarkt.env"), "TRANSFERMARKT_RELEASE_ROOT")
            m = re.search(r"release-([0-9a-fA-F]{7,40})", root)
            if m:
                return m.group(1)[:8]
        elif site_id == "clubelo":
            acc = Path("/root/watchdog/state/clubelo-accepted")
            if acc.is_file():
                val = acc.read_text(encoding="utf-8", errors="replace").strip()
                if val:
                    return val[:8]
            for j in (
                Path("/var/lib/dpf/clubelo/deliveries/journal.log"),
                Path("/root/clubelo-deliveries/journal.log"),
            ):
                if j.is_file():
                    lines = j.read_text(encoding="utf-8", errors="replace").splitlines()[-20:]
                    for ln in reversed(lines):
                        m = re.search(r"\bsha=([0-9a-fA-F]{7,40})", ln)
                        if m:
                            return m.group(1)[:8]
        elif site_id == "understat":
            acc = Path("/root/watchdog/state/understat-accepted")
            if acc.is_file():
                val = acc.read_text(encoding="utf-8", errors="replace").strip()
                if val:
                    return val[:8]
    except OSError:
        pass
    return (meta.get("prod_sha") or "")[:8]


def count_master_gap(site_id: str, prod_sha: str, repo: Path = REPO_ROOT) -> int | None:
    """Count commits in HEAD ahead of prod_sha touching site_id (local git only)."""
    sha = (prod_sha or "").strip()
    if not sha or not repo.is_dir():
        return None
    rc_ok, _, _ = run_cmd(["git", "-C", str(repo), "--no-optional-locks", "cat-file", "-e", f"{sha}^{{commit}}"], timeout=5)
    if rc_ok != 0:
        return None
    pathspecs = [
        f"scrapers/{site_id}",
        f"configs/{site_id}",
        f"deploy/{site_id}",
        f":(glob)dags/**/*{site_id}*",
    ]
    rc, out, _ = run_cmd(
        ["git", "-C", str(repo), "--no-optional-locks", "rev-list", "--count", f"{sha}..HEAD", "--", *pathspecs],
        timeout=5,
    )
    if rc == 0 and out.strip().isdigit():
        return int(out.strip())
    return None


def _read_swap_pct() -> int | None:
    try:
        info: dict[str, int] = {}
        for ln in Path("/proc/meminfo").read_text(encoding="utf-8", errors="replace").splitlines():
            parts = ln.split()
            if len(parts) >= 2 and parts[1].isdigit():
                info[parts[0].rstrip(":")] = int(parts[1])
        total = info.get("SwapTotal", 0)
        free = info.get("SwapFree", 0)
        if total > 0:
            return int(round(((total - free) * 100.0) / total))
    except OSError:
        pass
    return None


def parse_ledger_today_bytes(
    ledger_path: Path,
    today_utc: str,
    max_tail_bytes: int = 8 * 1024 * 1024,
) -> int:
    """Sum metered byte events for *today_utc* from the tail of ``paid_requests.jsonl``."""
    if not ledger_path.is_file():
        return 0
    try:
        with ledger_path.open("rb") as fh:
            fh.seek(0, 2)
            size = fh.tell()
            pos = max(0, size - max_tail_bytes)
            fh.seek(pos)
            lines = fh.read().decode("utf-8", errors="replace").splitlines()
    except OSError:
        return 0

    if pos > 0 and lines:
        lines = lines[1:]

    total = 0
    for raw in lines:
        s = raw.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except ValueError:
            continue
        if not isinstance(obj, dict):
            continue
        ts = str(obj.get("occurred_at") or obj.get("ts") or obj.get("timestamp") or "")
        if not ts.startswith(today_utc):
            continue
        ev_type = obj.get("event_type")
        if ev_type == "bytes":
            total += int(obj.get("bytes") or 0)
        elif ev_type is None:
            if obj.get("total_bytes") is not None:
                total += int(obj.get("total_bytes") or 0)
            elif obj.get("bytes") is not None:
                total += int(obj.get("bytes") or 0)
            else:
                total += int(obj.get("up_bytes") or 0) + int(obj.get("down_bytes") or 0)
    return max(0, total)


def fetch_gateway_health(container: str) -> dict[str, Any]:
    """Query container's credential-free local ``/health`` endpoint via docker exec."""
    code = (
        "import urllib.request; "
        "print(urllib.request.urlopen('http://127.0.0.1:8899/health', timeout=3).read().decode())"
    )
    rc, out, _ = run_cmd(["docker", "exec", container, "python3", "-c", code], timeout=6)
    if rc != 0 or not out.strip():
        return {}
    try:
        data = json.loads(out.strip().splitlines()[-1])
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    return {
        k: v
        for k, v in data.items()
        if k
        in {
            "live_exit_count",
            "dead_exit_count",
            "configured_pool_count",
            "exit_pool_status",
            "registry_bytes",
            "registry_limit_bytes",
            "transfermarkt_source_stop",
            "transfermarkt_stream_pause_until",
            "provider_rejected_connects",
        }
    }


def collect_proxy_spend(
    now: datetime,
    all_containers: dict[str, Any],
    gateways: tuple[tuple[str, str, str, Path], ...] = PROXY_GATEWAYS,
    usd_per_gib: float = 4.0,
) -> dict[str, Any]:
    """Collect paid proxy spend, budget headroom, exits, and ledger sizes (0 Trino)."""
    today_utc = now.astimezone(timezone.utc).strftime("%Y-%m-%d")
    now_epoch = now.timestamp()
    rows: list[dict[str, Any]] = []
    alerts: list[str] = []
    total_today_mib = 0.0

    for gw_id, title, container, state_dir in gateways:
        bytes_path = state_dir / "bytes.json"
        ledger_path = state_dir / "paid_requests.jsonl"
        cinfo = all_containers.get(container) or {}
        running = cinfo.get("status") == "running"

        today_bytes = 0
        budget_bytes: int | None = None
        total_mb_cum: float | None = None
        if bytes_path.is_file():
            try:
                bdata = json.loads(bytes_path.read_text(encoding="utf-8", errors="replace"))
            except (OSError, ValueError):
                bdata = {}
            daily = bdata.get("daily") if isinstance(bdata.get("daily"), dict) else {}
            if daily.get("budget_bytes") is not None:
                try:
                    budget_bytes = int(daily["budget_bytes"])
                except (TypeError, ValueError):
                    budget_bytes = None
            if daily.get("day") == today_utc:
                try:
                    today_bytes = max(0, int(daily.get("total_bytes") or 0))
                except (TypeError, ValueError):
                    today_bytes = 0
            if bdata.get("total_mb") is not None:
                try:
                    total_mb_cum = round(float(bdata["total_mb"]), 1)
                except (TypeError, ValueError):
                    total_mb_cum = None

        ledger_mib = 0.0
        if ledger_path.is_file():
            try:
                ledger_mib = round(ledger_path.stat().st_size / (1024 * 1024), 1)
            except OSError:
                ledger_mib = 0.0

        if budget_bytes is None and today_bytes == 0 and ledger_path.is_file():
            today_bytes = parse_ledger_today_bytes(ledger_path, today_utc)

        health = fetch_gateway_health(container) if running else {}
        live_exits = health.get("live_exit_count")
        dead_exits = health.get("dead_exit_count")
        reg_bytes = health.get("registry_bytes")
        reg_limit = health.get("registry_limit_bytes")
        reg_pct: float | None = None
        if isinstance(reg_bytes, int) and isinstance(reg_limit, int) and reg_limit > 0:
            reg_pct = round((reg_bytes * 100.0) / reg_limit, 1)

        today_mib = round(today_bytes / (1024 * 1024), 2)
        budget_mib = round(budget_bytes / (1024 * 1024), 1) if budget_bytes else None
        pct_used = round((today_mib * 100.0) / budget_mib, 1) if budget_mib else None
        est_usd = round((today_mib / 1024.0) * usd_per_gib, 3)
        total_today_mib += today_mib

        notes: list[str] = []
        stop = health.get("transfermarkt_source_stop")
        if isinstance(stop, dict) and float(stop.get("until") or 0) > now_epoch:
            until_msk = datetime.fromtimestamp(float(stop["until"]), tz=MSK).strftime("%H:%M МСК")
            reason = str(stop.get("reason") or "stop")
            notes.append(f"пауза ({reason}) до {until_msk}")
        if budget_mib is None:
            notes.append("нет суточного лимита")

        if pct_used is not None and pct_used >= 80.0:
            alerts.append(f"{title}: израсходовано {pct_used:.0f}% суточного лимита ({today_mib:.1f}/{budget_mib:.0f} МБ)")
        elif budget_mib is None and today_mib >= 100.0:
            alerts.append(f"{title}: {today_mib:.1f} МБ за день без суточного лимита")
        if isinstance(dead_exits, int) and dead_exits > 0:
            alerts.append(f"{title}: мёртвых выходов {dead_exits} (живых {live_exits})")
        elif running and live_exits == 0:
            alerts.append(f"{title}: 0 живых прокси-выходов")
        if ledger_mib >= 500.0:
            alerts.append(f"{title}: неротируемый paid_requests.jsonl {ledger_mib:.0f} МБ")
        if reg_pct is not None and reg_pct >= 85.0:
            alerts.append(f"{title}: реестр шлюза {reg_pct:.0f}% лимита")

        rows.append(
            {
                "id": gw_id,
                "title": title,
                "container": container,
                "running": running,
                "today_mib": today_mib,
                "budget_mib": budget_mib,
                "pct_used": pct_used,
                "est_usd": est_usd,
                "total_mb_cumulative": total_mb_cum,
                "ledger_mib": ledger_mib,
                "live_exits": live_exits,
                "dead_exits": dead_exits,
                "registry_pct": reg_pct,
                "note": "; ".join(notes),
            }
        )

    total_today_mib = round(total_today_mib, 2)
    est_usd_today = round((total_today_mib / 1024.0) * usd_per_gib, 2)
    return {
        "day_utc": today_utc,
        "usd_per_gib": usd_per_gib,
        "total_today_mib": total_today_mib,
        "est_usd_today": est_usd_today,
        "rows": rows,
        "alerts": alerts,
    }


_RUNTIME_NEEDS_OWNER_FILES: dict[str, Path] = {
    "espn": Path("/var/lib/dpf/espn/state/needs_owner.json"),
    "clubelo": Path("/root/watchdog/state/clubelo-needs-owner.json"),
    "understat": Path("/root/watchdog/state/understat-needs-owner.json"),
    "whoscored": Path("/root/watchdog/state/whoscored-needs-owner.json"),
}


def _read_runtime_needs_owner(site_id: str) -> list[str]:
    path = _RUNTIME_NEEDS_OWNER_FILES.get(site_id)
    if path is None or not path.is_file():
        return []
    data = _read_json_safe(path)
    if not data or data.get("verdict") != "NEEDS_OWNER":
        return []
    reasons = data.get("owner_reasons")
    if isinstance(reasons, list):
        return [str(r) for r in reasons if str(r).strip()]
    return []


def collect_control_plane(now: datetime, server_card: dict[str, Any]) -> dict[str, Any]:
    """Collect local delivery gap, owner decision queue, and repo/host hygiene."""
    del now, server_card  # reserved for future time/load correlation without changing signature
    delivery_rows: list[dict[str, Any]] = []
    owner_queue: list[dict[str, Any]] = []
    oversized_handoffs: list[str] = []

    for site_id, title in CONTROL_PLANE_SOURCES:
        hpath = HANDOFFS_DIR / f"{site_id}-latest.md"
        meta = parse_handoff_meta(hpath)
        if hpath.is_file() and hpath.stat().st_size > 15360:
            oversized_handoffs.append(f"{hpath.name} ({hpath.stat().st_size // 1024}КБ)")
        prod_sha = resolve_source_prod_sha(site_id, meta)
        pending = count_master_gap(site_id, prod_sha)
        mode = (meta.get("delivery_mode") or "manual").lower()
        runtime_reasons = _read_runtime_needs_owner(site_id)
        needs_owner = (meta.get("needs_owner") or "").lower() == "true" or bool(runtime_reasons)
        owner_action = (meta.get("owner_action") or "").strip()
        if not owner_action and runtime_reasons:
            owner_action = "NEEDS_OWNER: " + "; ".join(runtime_reasons[:3])

        delivery_rows.append(
            {
                "site_id": site_id,
                "title": title,
                "prod_sha": prod_sha or "?",
                "pending_commits": pending,
                "delivery_mode": mode,
                "needs_owner": needs_owner,
                "owner_action": owner_action,
            }
        )
        if needs_owner or (mode in ("manual", "off") and (pending or 0) > 0):
            reason = owner_action or f"в master +{pending} коммит(ов) (режим {mode})"
            owner_queue.append(
                {
                    "site_id": site_id,
                    "title": title,
                    "reason": reason,
                    "pending_commits": pending,
                }
            )

    worktrees_count: int | None = None
    if REPO_ROOT.is_dir():
        rc_wt, out_wt, _ = run_cmd(
            ["git", "-C", str(REPO_ROOT), "--no-optional-locks", "worktree", "list", "--porcelain"],
            timeout=5,
        )
        if rc_wt == 0:
            worktrees_count = sum(1 for ln in out_wt.splitlines() if ln.startswith("worktree "))

    return {
        "delivery_rows": delivery_rows,
        "owner_queue": owner_queue,
        "hygiene": {
            "worktrees_count": worktrees_count,
            "oversized_handoffs": oversized_handoffs,
            "swap_used_pct": _read_swap_pct(),
        },
    }


def _read_json_safe(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _systemctl_is_enabled(unit: str) -> str:
    rc, out, _ = run_cmd(["systemctl", "is-enabled", unit], timeout=5)
    state = (out or "").strip().splitlines()[0] if (out or "").strip() else ""
    if state:
        return state
    return "missing" if rc != 0 else "enabled"


def collect_timer_contours(
    now: datetime,
    all_containers: dict[str, dict[str, Any]] | None = None,
    *,
    identity_monitoring_dir: Path = Path("/var/lib/dpf/identity/monitoring"),
    sofifa_logs_dir: Path = Path("/var/lib/dpf/sofifa/logs"),
    unit_state_fn: Any = None,
) -> list[dict[str, Any]]:
    """Zero-Trino status for one-shot systemd timer contours (identity & sofifa)."""
    check_unit = unit_state_fn or _systemctl_is_enabled
    containers = all_containers or {}
    cards: list[dict[str, Any]] = []

    # 1. Identity (daily entity resolution)
    id_timer = check_unit("dpf-identity-daily.timer")
    id_timer_enabled = id_timer in ("enabled", "enabled-runtime")
    id_legacy_running = (containers.get("identity-airflow-scheduler") or {}).get("status") == "running"
    id_last = _read_json_safe(identity_monitoring_dir / "timer_last.json")
    id_metrics = _read_json_safe(identity_monitoring_dir / "latest.json")
    id_meta: list[str] = [
        f"Режим: {'таймер' if id_timer_enabled else ('Airflow 24/7' if id_legacy_running else 'выключен')}",
    ]
    id_inv_obj = (id_metrics or {}).get("invariants")
    id_life_obj = (id_metrics or {}).get("lifecycle")
    id_rq_obj = (id_metrics or {}).get("review_queue")
    id_invariants_ok = id_inv_obj.get("all_ok") if isinstance(id_inv_obj, dict) else None
    id_cb_ok = id_life_obj.get("circuit_breaker_ok") if isinstance(id_life_obj, dict) else None
    id_entities = id_life_obj.get("active_entities_total") if isinstance(id_life_obj, dict) else None
    id_open_q = id_rq_obj.get("open_total") if isinstance(id_rq_obj, dict) else None
    if id_entities is not None:
        id_meta.append(f"Сущностей: {id_entities}")
    if id_open_q is not None:
        id_meta.append(f"Очередь: {id_open_q}")
    id_ts = parse_iso_utc((id_last or {}).get("finished_at_utc")) or parse_iso_utc(
        (id_metrics or {}).get("generated_at_utc")
    )
    if id_ts is not None:
        id_meta.append(f"Последний прогон: {fmt_msk(id_ts)}")
    if not id_timer_enabled and not id_legacy_running:
        id_level = "pause"
        id_summary = "Таймер и планировщик выключены (0 МБ RAM)"
    elif id_timer_enabled and (id_last or {}).get("status") == "failed":
        id_level = "red"
        id_step = str((id_last or {}).get("failed_step") or "")
        id_summary = f"Сбой таймера identity (шаг: {id_step or 'неизвестно'})"
    elif id_invariants_ok is False or id_cb_ok is False:
        id_level = "red"
        id_summary = "Нарушен инвариант или сработал предохранитель identity"
    elif id_ts is None:
        id_level = "yellow"
        id_summary = "Нет свежего отчёта о прогоне identity"
    elif (now - id_ts) > timedelta(hours=36):
        id_level = "yellow"
        id_summary = "Последний прогон identity старше 36 ч"
    else:
        id_level = "green"
        id_summary = "Штатно (суточный цикл в норме)"
    cards.append(
        {
            "id": "timer_identity",
            "title": "Identity (суточная склейка)",
            "level": id_level,
            "summary": id_summary,
            "meta": id_meta,
            "timer_state": id_timer,
        }
    )

    # 2. SoFIFA v2 (rare collection, disabled by default)
    sf_timer = check_unit("dpf-sofifa-collect.timer")
    sf_timer_enabled = sf_timer in ("enabled", "enabled-runtime")
    sf_legacy_running = (containers.get("sofifa-airflow-scheduler") or {}).get("status") == "running"
    sf_last = _read_json_safe(sofifa_logs_dir / "timer_last.json")
    sf_ts = parse_iso_utc((sf_last or {}).get("finished_at_utc"))
    sf_meta: list[str] = [
        f"Режим: {'таймер' if sf_timer_enabled else ('Airflow 24/7 (пауза)' if sf_legacy_running else 'выключен (0 МБ RAM)')}",
    ]
    if sf_ts is not None:
        sf_meta.append(f"Последний прогон: {fmt_msk(sf_ts)}")
    if sf_timer_enabled and (sf_last or {}).get("status") == "failed":
        sf_level = "red"
        sf_summary = "Сбой последнего запуска таймера SoFIFA v2"
    elif not sf_timer_enabled:
        sf_level = "pause"
        sf_summary = (
            "Планировщик 24/7 ещё запущен (ожидает перевода на таймер)"
            if sf_legacy_running
            else "Таймер выключен (0 МБ RAM в простое)"
        )
    elif sf_ts is None or (now - sf_ts) > timedelta(days=9):
        sf_level = "yellow"
        sf_summary = "Нет свежего успешного запуска SoFIFA v2 (> 9 дн.)"
    else:
        sf_level = "green"
        sf_summary = "Штатно (недельный цикл в норме)"
    cards.append(
        {
            "id": "timer_sofifa",
            "title": "SoFIFA v2 (редкий сбор)",
            "level": sf_level,
            "summary": sf_summary,
            "meta": sf_meta,
            "timer_state": sf_timer,
        }
    )
    return cards


def render_timer_contours_html(timer_contours: list[dict[str, Any]] | None) -> str:
    if not timer_contours:
        return ""
    cards_html = "\n".join(render_card_html(c) for c in timer_contours)
    return f"""
    <div class="section-label">Редкие контуры (systemd-таймеры)</div>
    <section class="grid">
      {cards_html}
    </section>"""


def collect_snapshot(now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    needed_containers = sorted(
        set(CORE_CONTAINERS)
        | set(SCHEDULER_CONTAINERS)
        | set(PROXY_CONTAINERS)
        | {
            "sofascore-airflow-metadb",
            "sofascore_gw_players",
            "fotmob-airflow-metadb",
            "whoscored-airflow-metadb",
            "whoscored_flaresolverr",
            "espn-live-airflow-metadb-1",
            "transfermarkt-airflow-metadb",
            "transfermarkt_gw",
            "identity-airflow-scheduler",
            "sofifa-airflow-scheduler",
        }
    )
    all_containers = inspect_containers(needed_containers)

    server_card = collect_server_card(now, all_containers)
    ss_logs = resolve_sofascore_logs()
    shared_logs = Path("/root/data-platform-football/logs")

    sites = [
        evaluate_standard_site(
            site_id="sofascore",
            title="SofaScore",
            now=now,
            metadb="sofascore-airflow-metadb",
            log_root=ss_logs,
            primary_dag="dag_refresh_sofascore_all_mens",
            secondary_dags=("dag_backfill_sofascore_all_mens", "dag_players_sofascore_all_mens"),
            required_containers=(
                "sofascore-airflow-metadb",
                "sofascore-airflow-scheduler",
                "sofascore_gw_951",
                "sofascore_gw_history",
            ),
            all_containers=all_containers,
            stale_hours=14.0,
            extra_meta_fn=_sofascore_extra,
        ),
        evaluate_standard_site(
            site_id="fotmob",
            title="FotMob",
            now=now,
            metadb="fotmob-airflow-metadb",
            log_root=Path("/root/dpf-fotmob-930-runtime/logs"),
            primary_dag="dag_ingest_fotmob",
            secondary_dags=("dag_orchestrate_fotmob", "dag_refresh_fotmob_c1"),
            required_containers=("fotmob-airflow-metadb", "fotmob-airflow-scheduler"),
            all_containers=all_containers,
            stale_hours=18.0,
            extra_meta_fn=lambda: _fotmob_extra(now),
        ),
        evaluate_standard_site(
            site_id="whoscored",
            title="WhoScored",
            now=now,
            metadb="whoscored-airflow-metadb",
            log_root=_resolve_whoscored_logs(),
            primary_dag="dag_ingest_whoscored",
            secondary_dags=("dag_backfill_whoscored",),
            required_containers=(
                "whoscored-airflow-metadb",
                "whoscored-airflow-scheduler",
                "whoscored_flaresolverr",
            ),
            all_containers=all_containers,
            stale_hours=20.0,
            extra_meta_fn=_whoscored_extra,
            green_lie_task_filter=("discover_catalog", "ingest_matches"),
        ),
        evaluate_standard_site(
            site_id="fbref",
            title="FBref",
            now=now,
            metadb="postgres",
            log_root=shared_logs,
            primary_dag="dag_ingest_fbref",
            secondary_dags=("dag_fbref_history_controller",),
            required_containers=("postgres", "airflow-scheduler", "fbref_proxy_filter"),
            all_containers=all_containers,
            stale_hours=14.0,
            extra_meta_fn=_fbref_extra,
        ),
        evaluate_standard_site(
            site_id="espn",
            title="ESPN",
            now=now,
            metadb="espn-live-airflow-metadb-1",
            log_root=Path("/var/lib/docker/volumes/espn_live_logs/_data"),
            primary_dag="dag_espn_current",
            required_containers=("espn-live-airflow-metadb-1", "espn-live-airflow-scheduler-1"),
            all_containers=all_containers,
            stale_hours=12.0,
            extra_meta_fn=_espn_extra,
        ),
        evaluate_standard_site(
            site_id="transfermarkt",
            title="Transfermarkt",
            now=now,
            metadb="transfermarkt-airflow-metadb",
            log_root=_resolve_transfermarkt_logs(),
            primary_dag="dag_ingest_transfermarkt",
            required_containers=(
                "transfermarkt-airflow-metadb",
                "transfermarkt-airflow-scheduler",
                "transfermarkt_gw",
            ),
            all_containers=all_containers,
            stale_hours=36.0,
            pause_reason_fn=_transfermarkt_pause_reason,
            extra_meta_fn=_transfermarkt_extra,
        ),
        evaluate_standard_site(
            site_id="clubelo",
            title="ClubElo",
            now=now,
            metadb="postgres",
            log_root=shared_logs,
            primary_dag="dag_ingest_clubelo",
            required_containers=("postgres", "airflow-scheduler", "clubelo-gw-clubelo_proxy_filter-1"),
            all_containers=all_containers,
            stale_hours=8.0,
            extra_meta_fn=_clubelo_extra,
        ),
        evaluate_standard_site(
            site_id="understat",
            title="Understat",
            now=now,
            metadb="postgres",
            log_root=shared_logs,
            primary_dag="dag_ingest_understat",
            required_containers=("postgres", "airflow-scheduler"),
            all_containers=all_containers,
            stale_hours=36.0,
            pause_reason_fn=_understat_pause_reason,
            extra_meta_fn=_understat_extra,
        ),
    ]

    timer_contours = collect_timer_contours(now, all_containers)
    active_timer_alerts = [c for c in timer_contours if c["level"] in ("red", "yellow")]
    cards = [server_card, *sites, *active_timer_alerts]
    counts = {
        "green": sum(1 for c in cards if c["level"] == "green"),
        "yellow": sum(1 for c in cards if c["level"] in ("yellow", "pause")),
        "red": sum(1 for c in cards if c["level"] == "red"),
    }
    overall = "red" if counts["red"] > 0 else ("yellow" if counts["yellow"] > 0 else "green")

    control_plane = collect_control_plane(now, server_card)
    proxy_spend = collect_proxy_spend(now, all_containers)

    return {
        "generated_at_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "generated_at_msk": fmt_msk(now),
        "generated_epoch": int(now.timestamp()),
        "overall": overall,
        "counts": counts,
        "server": server_card,
        "sites": sites,
        "timer_contours": timer_contours,
        "control_plane": control_plane,
        "proxy_spend": proxy_spend,
    }


def render_card_html(card: dict[str, Any], is_server: bool = False) -> str:
    lvl = card["level"]
    meta_info = LEVEL_META.get(lvl, LEVEL_META["yellow"])
    cid = html.escape(card["id"])
    title = html.escape(card["title"])
    summary = html.escape(card["summary"])
    pills = "".join(f'<span class="pill">{html.escape(m)}</span>' for m in card.get("meta", []))

    err_html = ""
    if card.get("error_copy"):
        preview = html.escape(card.get("error_preview") or "Есть детали для копирования")
        copy_body = html.escape(card["error_copy"])
        btn_label = "Скопировать ошибку" if lvl == "red" else "Скопировать детали"
        err_html = f"""
        <div class="err-box">
          <div class="err-row">
            <span class="err-preview">{preview}</span>
            <button type="button" class="copy-btn" data-target="err-{cid}">{btn_label}</button>
          </div>
          <details class="err-details">
            <summary>Показать текст для вставки в чат</summary>
            <pre id="err-{cid}">{copy_body}</pre>
          </details>
        </div>"""

    cls = f"card card-{lvl}" + (" card-server" if is_server else "")
    return f"""
    <article class="{cls}">
      <div class="card-head">
        <h2><span class="dot dot-{lvl}" aria-hidden="true"></span>{title}</h2>
        <span class="badge badge-{lvl}">{meta_info['badge']}</span>
      </div>
      <p class="card-summary">{summary}</p>
      <div class="pills">{pills}</div>
      {err_html}
    </article>"""


def render_control_plane_html(control_plane: dict[str, Any] | None) -> str:
    if not control_plane:
        return ""
    rows = control_plane.get("delivery_rows") or []
    queue = control_plane.get("owner_queue") or []
    hyg = control_plane.get("hygiene") or {}

    wt = hyg.get("worktrees_count")
    swap_pct = hyg.get("swap_used_pct")
    oversized = hyg.get("oversized_handoffs") or []

    pills = []
    if wt is not None:
        pills.append(f'<span class="pill">Worktrees: {int(wt)}</span>')
    if swap_pct is not None:
        pills.append(f'<span class="pill">Swap: {int(swap_pct)}%</span>')
    pills.append(
        '<span class="pill">Handoffs &gt;15КБ: '
        + (html.escape(", ".join(oversized)) if oversized else "0")
        + "</span>"
    )

    queue_html = '<p class="card-summary">Очередь решений владельца пуста.</p>'
    if queue:
        items = "".join(
            f"<li><strong>{html.escape(str(q['title']))}:</strong> "
            f"{html.escape(str(q['reason']))}</li>"
            for q in queue
        )
        queue_html = f'<ul class="queue-list">{items}</ul>'

    tr_list = []
    for r in rows:
        pend = r.get("pending_commits")
        pend_txt = "?" if pend is None else ("0" if pend == 0 else f"+{int(pend)}")
        act = str(r.get("owner_action") or "")
        if not act and r.get("needs_owner"):
            act = "требуется решение"
        tr_list.append(
            "<tr>"
            f"<td><strong>{html.escape(str(r.get('title') or r.get('site_id')))}</strong></td>"
            f"<td class=\"mono\">{html.escape(str(r.get('prod_sha') or '?'))}</td>"
            f"<td class=\"mono\">{html.escape(pend_txt)}</td>"
            f"<td>{html.escape(str(r.get('delivery_mode') or 'manual'))}</td>"
            f"<td>{html.escape(act or '—')}</td>"
            "</tr>"
        )

    level = "yellow" if (queue or oversized or (swap_pct or 0) > 80) else "green"
    badge = f"Решений: {len(queue)}" if queue else "Чисто"
    return f"""
    <div class="section-label">Очередь решений, доставка master ↔ prod и гигиена</div>
    <article class="card card-{level}">
      <div class="card-head">
        <h2><span class="dot dot-{level}" aria-hidden="true"></span>Пульт доставки и решений</h2>
        <span class="badge badge-{level}">{html.escape(badge)}</span>
      </div>
      {queue_html}
      <div class="pills">{"".join(pills)}</div>
      <div style="overflow-x:auto">
        <table class="ctrl-table">
          <thead><tr><th>Источник</th><th>Бой SHA</th><th>В master</th><th>Доставка</th><th>Ожидает</th></tr></thead>
          <tbody>{"".join(tr_list)}</tbody>
        </table>
      </div>
    </article>"""


def render_proxy_spend_html(proxy_spend: dict[str, Any] | None) -> str:
    if not proxy_spend:
        return ""
    rows = proxy_spend.get("rows") or []
    alerts = proxy_spend.get("alerts") or []
    total_mib = float(proxy_spend.get("total_today_mib") or 0.0)
    est_usd = float(proxy_spend.get("est_usd_today") or 0.0)

    level = "yellow" if alerts else "green"
    badge = f"Внимание: {len(alerts)}" if alerts else f"~${est_usd:.2f} / сут"

    alerts_html = ""
    if alerts:
        items = "".join(f"<li>{html.escape(str(a))}</li>" for a in alerts)
        alerts_html = f'<ul class="queue-list">{items}</ul>'

    tr_list: list[str] = []
    for r in rows:
        t_mib = float(r.get("today_mib") or 0.0)
        b_mib = r.get("budget_mib")
        pct = r.get("pct_used")
        if b_mib is not None:
            cap_txt = f"{t_mib:.1f} / {float(b_mib):.0f} МБ ({pct:.0f}%)"
        else:
            cap_txt = f"{t_mib:.1f} МБ / нет лимита"
        usd_txt = f"${float(r.get('est_usd') or 0.0):.2f}"
        live = r.get("live_exits")
        dead = r.get("dead_exits")
        if live is not None:
            exits_txt = f"{int(live)} ок / {int(dead or 0)} dead"
        else:
            exits_txt = "работает" if r.get("running") else "остановлен"
        ledger_txt = f"{float(r.get('ledger_mib') or 0.0):.0f} МБ"
        reg_pct = r.get("registry_pct")
        if reg_pct is not None:
            ledger_txt += f" · реестр {float(reg_pct):.0f}%"
        note = str(r.get("note") or "—")
        tr_list.append(
            "<tr>"
            f"<td><strong>{html.escape(str(r.get('title') or r.get('id')))}</strong></td>"
            f"<td class=\"mono\">{html.escape(cap_txt)}</td>"
            f"<td class=\"mono\">{html.escape(usd_txt)}</td>"
            f"<td class=\"mono\">{html.escape(exits_txt)}</td>"
            f"<td class=\"mono\">{html.escape(ledger_txt)}</td>"
            f"<td>{html.escape(note)}</td>"
            "</tr>"
        )

    return f"""
    <div class="section-label">Платные прокси (Decodo)</div>
    <article class="card card-{level}">
      <div class="card-head">
        <h2><span class="dot dot-{level}" aria-hidden="true"></span>Трафик и бюджеты шлюзов ({total_mib:.1f} МБ сегодня)</h2>
        <span class="badge badge-{level}">{html.escape(badge)}</span>
      </div>
      {alerts_html}
      <p class="card-summary">Оценка по факту байтов на шлюзах (~${float(proxy_spend.get('usd_per_gib') or 4.0):.0f}/GiB, 0 запросов к Trino). WhoScored пока ходит в Decodo (proxys.txt) напрямую без шлюза.</p>
      <div style="overflow-x:auto">
        <table class="ctrl-table">
          <thead><tr><th>Шлюз</th><th>Сегодня / лимит</th><th>~$</th><th>Выходы</th><th>Лог / реестр</th><th>Примечание</th></tr></thead>
          <tbody>{"".join(tr_list)}</tbody>
        </table>
      </div>
    </article>"""


def render_html(snapshot: dict[str, Any]) -> str:
    counts = snapshot["counts"]
    gen_msk = html.escape(snapshot["generated_at_msk"])
    gen_epoch = int(snapshot["generated_epoch"])
    server_html = render_card_html(snapshot["server"], is_server=True)
    sites_html = "\n".join(render_card_html(s) for s in snapshot["sites"])
    timer_html = render_timer_contours_html(snapshot.get("timer_contours"))
    control_html = render_control_plane_html(snapshot.get("control_plane"))
    proxy_html = render_proxy_spend_html(snapshot.get("proxy_spend"))

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="robots" content="noindex, nofollow">
  <meta name="color-scheme" content="light dark">
  <title>Статус платформы — 8 сайтов и сервер</title>
  <style>
    :root {{
      --bg: light-dark(#f6f7f9, #141619);
      --panel: light-dark(#ffffff, #1d2025);
      --soft: light-dark(#f0f2f5, #262a31);
      --ink: light-dark(#1d2025, #f1f3f5);
      --muted: light-dark(#5c6370, #a3aab7);
      --line: light-dark(#dfe3e8, #323741);
      --green: light-dark(#15803d, #22c55e);
      --green-bg: light-dark(#dcfce7, rgba(34,197,94,0.14));
      --yellow: light-dark(#b45309, #f59e0b);
      --yellow-bg: light-dark(#fef3c7, rgba(245,158,11,0.15));
      --red: light-dark(#b91c1c, #ef4444);
      --red-bg: light-dark(#fee2e2, rgba(239,68,68,0.16));
      --btn: light-dark(#1f2329, #eef1f5);
      --btn-ink: light-dark(#ffffff, #17191d);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      background: var(--bg);
      color: var(--ink);
      font: 15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
      padding: 24px 18px 48px;
    }}
    .wrap {{ max-width: 1180px; margin: 0 auto; }}
    .top {{
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 16px;
      flex-wrap: wrap;
      padding-bottom: 18px;
      border-bottom: 1px solid var(--line);
      margin-bottom: 20px;
    }}
    h1 {{
      margin: 0 0 4px;
      font: 600 24px/1.2 Georgia, serif;
      letter-spacing: -0.3px;
    }}
    .sub {{ color: var(--muted); font-size: 13px; }}
    .summary-chips {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }}
    .chip {{
      padding: 5px 11px;
      border-radius: 999px;
      font-size: 13px;
      font-weight: 600;
      border: 1px solid var(--line);
      background: var(--panel);
    }}
    .chip-green {{ color: var(--green); background: var(--green-bg); border-color: transparent; }}
    .chip-yellow {{ color: var(--yellow); background: var(--yellow-bg); border-color: transparent; }}
    .chip-red {{ color: var(--red); background: var(--red-bg); border-color: transparent; }}
    .section-label {{
      font-size: 12px;
      font-weight: 600;
      letter-spacing: 1px;
      text-transform: uppercase;
      color: var(--muted);
      margin: 18px 0 10px;
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(340px, 1fr));
      gap: 14px;
    }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-left-width: 5px;
      border-radius: 10px;
      padding: 16px 18px;
      display: flex;
      flex-direction: column;
      gap: 10px;
    }}
    .card-server {{ margin-bottom: 8px; }}
    .card-green {{ border-left-color: var(--green); }}
    .card-yellow, .card-pause {{ border-left-color: var(--yellow); }}
    .card-red {{ border-left-color: var(--red); }}
    .card-head {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }}
    .card-head h2 {{
      margin: 0;
      font-size: 17px;
      font-weight: 600;
      display: flex;
      align-items: center;
      gap: 8px;
    }}
    .dot {{
      width: 10px;
      height: 10px;
      border-radius: 50%;
      display: inline-block;
      flex-shrink: 0;
    }}
    .dot-green {{ background: var(--green); }}
    .dot-yellow, .dot-pause {{ background: var(--yellow); }}
    .dot-red {{ background: var(--red); }}
    .badge {{
      font-size: 12px;
      font-weight: 600;
      padding: 3px 9px;
      border-radius: 999px;
      white-space: nowrap;
    }}
    .badge-green {{ color: var(--green); background: var(--green-bg); }}
    .badge-yellow, .badge-pause {{ color: var(--yellow); background: var(--yellow-bg); }}
    .badge-red {{ color: var(--red); background: var(--red-bg); }}
    .card-summary {{ margin: 0; font-size: 14px; color: var(--ink); }}
    .pills {{ display: flex; flex-wrap: wrap; gap: 6px; }}
    .pill {{
      font-size: 12px;
      color: var(--muted);
      background: var(--soft);
      padding: 2px 8px;
      border-radius: 6px;
    }}
    .err-box {{
      margin-top: 2px;
      padding-top: 10px;
      border-top: 1px dashed var(--line);
      display: flex;
      flex-direction: column;
      gap: 8px;
    }}
    .err-row {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }}
    .err-preview {{
      font-size: 12.5px;
      color: var(--muted);
      flex: 1 1 180px;
      word-break: break-word;
    }}
    .copy-btn {{
      background: var(--btn);
      color: var(--btn-ink);
      border: 0;
      border-radius: 6px;
      padding: 6px 12px;
      font: 600 12.5px/1.2 inherit;
      cursor: pointer;
      white-space: nowrap;
    }}
    .copy-btn:active {{ transform: translateY(1px); }}
    .copy-btn.copied {{ background: var(--green); color: #fff; }}
    .err-details summary {{
      font-size: 12px;
      color: var(--muted);
      cursor: pointer;
      user-select: none;
    }}
    .err-details pre {{
      margin: 8px 0 0;
      padding: 10px;
      border-radius: 6px;
      background: var(--soft);
      font: 12px/1.45 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      white-space: pre-wrap;
      word-break: break-word;
      max-height: 240px;
      overflow: auto;
    }}
    .ctrl-table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
    }}
    .ctrl-table th, .ctrl-table td {{
      text-align: left;
      padding: 6px 8px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
    }}
    .ctrl-table th {{
      color: var(--muted);
      font-weight: 600;
      font-size: 12px;
    }}
    .mono {{
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 12px;
    }}
    .queue-list {{
      margin: 0;
      padding-left: 18px;
      font-size: 13.5px;
    }}
    .queue-list li {{ margin: 4px 0; }}
    @media (max-width: 600px) {{
      body {{ padding: 16px 12px 36px; }}
      .grid {{ grid-template-columns: 1fr; }}
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <header class="top">
      <div>
        <h1>Статус платформы</h1>
        <div class="sub">
          Обновлено: <strong>{gen_msk}</strong> (<span id="age-label" data-epoch="{gen_epoch}">каждые 30 мин</span>) · без запросов к Trino
        </div>
      </div>
      <div class="summary-chips">
        <span class="chip chip-green">ОК: {counts['green']}</span>
        <span class="chip chip-yellow">Пауза / Внимание: {counts['yellow']}</span>
        <span class="chip chip-red">Ошибка: {counts['red']}</span>
      </div>
    </header>

    <div class="section-label">Сервер</div>
    {server_html}

    <div class="section-label">8 сайтов-источников</div>
    <section class="grid">
      {sites_html}
    </section>
    {timer_html}
    {control_html}
    {proxy_html}
  </div>

  <script>
    (function () {{
      function copyText(text) {{
        if (navigator.clipboard && window.isSecureContext) {{
          return navigator.clipboard.writeText(text);
        }}
        return new Promise(function (resolve, reject) {{
          var ta = document.createElement("textarea");
          ta.value = text;
          ta.style.position = "fixed";
          ta.style.opacity = "0";
          document.body.appendChild(ta);
          ta.focus();
          ta.select();
          try {{
            document.execCommand("copy") ? resolve() : reject();
          }} catch (e) {{
            reject(e);
          }} finally {{
            document.body.removeChild(ta);
          }}
        }});
      }}

      document.querySelectorAll(".copy-btn").forEach(function (btn) {{
        var orig = btn.textContent;
        btn.addEventListener("click", function () {{
          var pre = document.getElementById(btn.getAttribute("data-target"));
          if (!pre) return;
          copyText(pre.textContent).then(function () {{
            btn.textContent = "Скопировано ✓";
            btn.classList.add("copied");
            setTimeout(function () {{
              btn.textContent = orig;
              btn.classList.remove("copied");
            }}, 2000);
          }});
        }});
      }});

      var ageEl = document.getElementById("age-label");
      var genEpoch = Number(ageEl ? ageEl.getAttribute("data-epoch") : 0);
      function updateAge() {{
        if (!ageEl || !genEpoch) return;
        var mins = Math.max(0, Math.round((Date.now() / 1000 - genEpoch) / 60));
        ageEl.textContent = mins <= 1 ? "только что" : (mins + " мин назад" + (mins > 45 ? " ⚠️ устарело" : ""));
      }}
      updateAge();
      setInterval(updateAge, 30000);
      setInterval(function () {{
        var hasOpenDetails = document.querySelector("details[open]");
        if (!hasOpenDetails) window.location.reload();
      }}, 300000);
    }})();
  </script>
</body>
</html>
"""


def atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def write_status_files(snapshot: dict[str, Any], out_dir: Path = DEFAULT_OUT_DIR) -> None:
    atomic_write(out_dir / "status.json", json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n")
    atomic_write(out_dir / "index.html", render_html(snapshot))


def split_two_sentences(text: str) -> list[str]:
    cleaned = redact_secrets(text)
    cleaned = re.sub(r"[`*_#>\[\]]+", "", cleaned)
    cleaned = " ".join(cleaned.split()).strip()
    if not cleaned:
        return []
    parts = [p.strip() for p in re.split(r"(?<=[.!?…])\s+(?=[А-ЯЁA-Z0-9])", cleaned) if p.strip()]
    normalized: list[str] = []
    for p in parts[:2]:
        if p[-1] not in ".!?…":
            p += "."
        normalized.append(p)
    return normalized


def fallback_two_sentences(snapshot: dict[str, Any]) -> str:
    srv = snapshot["server"]
    sites = snapshot["sites"]
    timers = [c for c in (snapshot.get("timer_contours") or []) if c.get("level") in ("red", "yellow")]
    greens = [s["title"] for s in sites if s["level"] == "green"]
    reds = [c["title"] for c in [*sites, *timers] if c["level"] == "red"]
    yellows = [c["title"] for c in [*sites, *timers] if c["level"] in ("yellow", "pause")]

    srv_txt = "Сервер в норме" if srv["level"] == "green" else f"Сервер требует внимания ({LEVEL_META[srv['level']]['badge'].lower()})"
    s1 = f"{srv_txt}, штатно работают {len(greens)} из {len(sites)} сайтов."
    if reds and yellows:
        s2 = f"Ошибки есть у {', '.join(reds)}, на паузе или с замечанием — {', '.join(yellows)}."
    elif reds:
        s2 = f"Разбора требуют ошибки у {', '.join(reds)}, остальные источники без сбоев."
    elif yellows:
        s2 = f"Красных поломок нет, на паузе или с замечанием остаются {', '.join(yellows)}."
    else:
        s2 = "Все источники и контейнеры работают чисто, активных поломок нет."
    return f"{s1} {s2}"


def generate_ai_two_sentences(snapshot: dict[str, Any], timeout: int = 25) -> str:
    if not Path(OPENCODE_BIN).is_file():
        return fallback_two_sentences(snapshot)

    brief_items = [
        {
            "card": c["title"],
            "status": LEVEL_META[c["level"]]["badge"],
            "summary": c["summary"],
            "issue": c.get("error_preview", "")[:140],
        }
        for c in [
            snapshot["server"],
            *snapshot["sites"],
            *[t for t in (snapshot.get("timer_contours") or []) if t.get("level") in ("red", "yellow")],
        ]
    ]
    prompt = (
        "Ты дежурный инженер платформы данных. По JSON-срезу ниже напиши РОВНО ДВА коротких "
        "простых предложения на русском языке для утреннего сообщения владельцу в Telegram. "
        "Первое предложение — как чувствует себя сервер и сколько сайтов работают штатно. "
        "Второе предложение — какие сайты с ошибкой или на паузе и почему (коротко, без длинных ID). "
        "Без приветствий, без списков, без эмодзи, без ссылок и без markdown.\n\n"
        + json.dumps(brief_items, ensure_ascii=False)
    )

    tmp_dir = tempfile.mkdtemp(prefix="status-ai-")
    try:
        rc, out, _ = run_cmd(
            [
                OPENCODE_BIN,
                "run",
                "--pure",
                "--dir",
                tmp_dir,
                "--format",
                "json",
                "--agent",
                "plan",
                "-m",
                OPENCODE_MODEL,
                prompt,
            ],
            timeout=timeout,
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    if rc != 0 or not out:
        return fallback_two_sentences(snapshot)

    chunks: list[str] = []
    for line in out.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if ev.get("type") == "text":
            part = ev.get("part") or {}
            if isinstance(part.get("text"), str):
                chunks.append(part["text"])

    sentences = split_two_sentences(" ".join(chunks))
    if len(sentences) != 2:
        return fallback_two_sentences(snapshot)
    return f"{sentences[0]} {sentences[1]}"


def format_telegram_message(snapshot: dict[str, Any], ai_two_sentences: str, url: str = STATUS_URL) -> str:
    srv = snapshot["server"]
    sites = snapshot["sites"]
    overall_emoji = LEVEL_META[snapshot["overall"]]["emoji"]

    by_group = {"red": [], "yellow": [], "green": []}
    active_timers = [t for t in (snapshot.get("timer_contours") or []) if t.get("level") in ("red", "yellow")]
    for card in [srv, *sites, *active_timers]:
        key = "yellow" if card["level"] == "pause" else card["level"]
        by_group[key].append(card["title"])

    traffic_lines = []
    if by_group["red"]:
        traffic_lines.append("🔴 Ошибка: " + ", ".join(by_group["red"]))
    if by_group["yellow"]:
        traffic_lines.append("🟡 Пауза / внимание: " + ", ".join(by_group["yellow"]))
    if by_group["green"]:
        traffic_lines.append("🟢 ОК: " + ", ".join(by_group["green"]))

    queue = (snapshot.get("control_plane") or {}).get("owner_queue") or []
    queue_line = ""
    if queue:
        titles = ", ".join(str(q.get("title") or q.get("site_id")) for q in queue[:6])
        if len(queue) > 6:
            titles += f" (+{len(queue) - 6})"
        queue_line = f"📌 Ждут решения ({len(queue)}): {titles}"

    proxy_line = ""
    pspend = snapshot.get("proxy_spend") or {}
    prows = pspend.get("rows") or []
    if prows:
        active_parts = [
            f"{r.get('title')} {float(r.get('today_mib') or 0):.1f}"
            for r in prows
            if float(r.get("today_mib") or 0) >= 0.5
        ]
        if not active_parts:
            active_parts = ["0 МБ"]
        palerts = pspend.get("alerts") or []
        warn = f" ⚠️ {len(palerts)}" if palerts else ""
        proxy_line = (
            f"💰 Прокси сегодня: {float(pspend.get('total_today_mib') or 0):.1f} МБ "
            f"(~${float(pspend.get('est_usd_today') or 0):.2f}){warn} · "
            + ", ".join(active_parts[:4])
        )

    parts = [
        f"{overall_emoji} Светофор платформы · {snapshot['generated_at_msk']}",
        *traffic_lines,
        "",
        ai_two_sentences.strip(),
    ]
    if queue_line:
        parts.append(queue_line)
    if proxy_line:
        parts.append(proxy_line)
    parts.append(url)
    return "\n".join(parts)


def tg_send_checked(text: str, env_path: Path = TG_ENV_PATH) -> str | None:
    try:
        env: dict[str, str] = {}
        for env_line in env_path.read_text(encoding="utf-8").splitlines():
            if "=" in env_line and not env_line.lstrip().startswith("#"):
                k, v = env_line.strip().split("=", 1)
                env[k] = v.strip("'\"")
        data = urllib.parse.urlencode(
            {
                "chat_id": env["TELEGRAM_CHAT_ID"],
                "text": text,
                "disable_web_page_preview": "true",
            }
        ).encode()
        req_url = f"https://api.telegram.org/bot{env['TELEGRAM_BOT_TOKEN']}/sendMessage"
        with urllib.request.urlopen(req_url, data, timeout=15) as resp:
            body = json.loads(resp.read())
    except Exception as exc:  # noqa: BLE001
        return redact_secrets(f"{type(exc).__name__}: {str(exc)[:200]}")
    return None if body.get("ok") else redact_secrets(str(body.get("description"))[:200])


def load_recent_snapshot(out_dir: Path, max_age_sec: int = 2100) -> dict[str, Any] | None:
    json_path = out_dir / "status.json"
    if not json_path.is_file():
        return None
    try:
        data = json.loads(json_path.read_text(encoding="utf-8"))
        epoch = int(data.get("generated_epoch") or 0)
        if (datetime.now(timezone.utc).timestamp() - epoch) <= max_age_sec:
            return data
    except (OSError, ValueError, TypeError):
        return None
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Сборщик страницы /status/ и утреннего светофора")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Каталог статики для Caddy")
    parser.add_argument("--notify", action="store_true", help="Отправить утренний светофор в Telegram")
    parser.add_argument(
        "--only-msk-hour",
        type=int,
        default=None,
        help="Выполнять только если текущий час по Москве равен указанному (0..23)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Не писать на диск при --dry-run с --notify и не слать в Telegram")
    parser.add_argument("--force-collect", action="store_true", help="Принудительно пересобрать срез перед --notify")
    args = parser.parse_args(argv)

    if args.only_msk_hour is not None:
        cur_msk_hour = datetime.now(MSK).hour
        if cur_msk_hour != args.only_msk_hour:
            return 0

    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("w") as lock_fh:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("status_page.py уже выполняется в другом процессе, пропуск.", file=sys.stderr)
            return 0

        snapshot = None
        if args.notify and not args.force_collect:
            snapshot = load_recent_snapshot(args.out_dir, max_age_sec=2100)

        if snapshot is None:
            snapshot = collect_snapshot()
            if not args.dry_run:
                write_status_files(snapshot, args.out_dir)

        if not args.notify:
            if args.dry_run:
                print(json.dumps(snapshot, ensure_ascii=False, indent=2))
            else:
                print(
                    f"[{snapshot['generated_at_msk']}] /status/ обновлён: "
                    f"ОК={snapshot['counts']['green']}, Внимание={snapshot['counts']['yellow']}, "
                    f"Ошибка={snapshot['counts']['red']}"
                )
            return 0

        ai_text = generate_ai_two_sentences(snapshot)
        msg = format_telegram_message(snapshot, ai_text, url=STATUS_URL)
        if args.dry_run:
            print(msg)
            return 0

        err = tg_send_checked(msg)
        if err:
            print(f"Ошибка отправки светофора в Telegram: {err}", file=sys.stderr)
            return 1
        print(f"[{snapshot['generated_at_msk']}] Утренний светофор отправлен в Telegram.")
        return 0


if __name__ == "__main__":
    sys.exit(main())
