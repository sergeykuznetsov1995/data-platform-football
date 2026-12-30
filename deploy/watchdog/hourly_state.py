#!/usr/bin/env python3
"""Часовой сборщик состояния платформы. Пишет в файл, никого не будит.

Зачем отдельно от morning_report.py:
  * утренняя сводка идёт раз в сутки и в Telegram — это ОПОВЕЩЕНИЕ;
  * этот скрипт идёт раз в час и в файл — это ЖУРНАЛ, по которому можно поднять
    картину после перезапуска сессии, сжатия контекста или через неделю
    («когда именно упало?», «сколько раз за сутки?», «росла ли очередь?»).

ПРИНЦИП: ни одного запроса к Trino. Сканы хранилища — это именно то, что 31.07
роняло seaweedfs-s3 (12 646 файлов на одну таблицу = столько же GET к шлюзу).
Часовой сборщик обязан быть бесплатным для хранилища: только procfs, docker
и метабазы Airflow. Тяжёлое (полнота, свежесть bronze) считает утренняя сводка.

Cron: 5 * * * * (каждый час в :05, чтобы не совпадать с волнами в :00)
Выход:
  /root/watchdog/hourly-state.log   — журнал с историей (append, чистится по возрасту)
  /root/watchdog/state-latest.md    — последний срез целиком (overwrite)
Ручной запуск: python3 hourly_state.py [--print]
"""
import glob
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone


def _atomic_write_text(target_path: str, content: str) -> None:
    directory = os.path.dirname(os.path.abspath(target_path)) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", dir=directory, text=True)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp_path, target_path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise

LOG = "/root/watchdog/hourly-state.log"
LATEST = "/root/watchdog/state-latest.md"
KEEP_LINES = 20000  # ~2 месяца при 14 строках в час

MEMORY_WATCH = ["seaweedfs-s3", "seaweedfs", "trino", "postgres", "lakekeeper"]
PROXY_FILTERS = ["proxy_filter", "fbref_proxy_filter", "sofascore_proxy_filter",
                 "sofascore_gw_951"]
METADBS = [
    ("shared", "postgres"),
    ("sofascore", "sofascore-airflow-metadb"),
    ("fotmob", "fotmob-airflow-metadb"),
    ("whoscored", "whoscored-airflow-metadb"),
]


def run(cmd, timeout=45):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return r.stdout.strip()
    except Exception:
        return ""


def psq(cont, sql, timeout=30):
    return run(f'docker exec {cont} psql -U airflow -d airflow -tAc "{sql}"', timeout)


def host_mem():
    mem = {}
    try:
        for line in open("/proc/meminfo"):
            k, _, v = line.partition(":")
            mem[k] = int(v.split()[0]) // 1024
    except Exception:
        return "host mem=? swap=?"
    avail = mem.get("MemAvailable", 0) / 1024
    total = mem.get("MemTotal", 0) / 1024
    sw_t = mem.get("SwapTotal", 0) / 1024
    sw_u = sw_t - mem.get("SwapFree", 0) / 1024
    la = ""
    try:
        la = open("/proc/loadavg").read().split()[0]
    except Exception:
        pass
    return f"host ram_avail={avail:.1f}/{total:.0f}G swap={sw_u:.1f}/{sw_t:.0f}G load={la}"


def containers():
    """anon (несбрасываемая память) против лимита + счётчик OOM.

    Именно anon, а не memory.current: в cgroup v2 файловый кэш растёт до самого
    лимита и это норма. Сравнение current с лимитом даёт ложную тревогу каждый день.
    """
    out = []
    for cont in MEMORY_WATCH:
        meta = run(f"docker inspect {cont} --format "
                   "'{{.State.Status}}|{{.RestartCount}}|{{.HostConfig.Memory}}|{{.Id}}'",
                   timeout=15)
        if not meta or "|" not in meta:
            out.append(f"{cont}=MISSING")
            continue
        status, restarts, limit, cid = (meta.split("|") + ["", "", "", ""])[:4]
        anon = peak = oom = 0.0
        base = f"/sys/fs/cgroup/system.slice/docker-{cid}.scope"
        try:
            m = re.search(r"^anon (\d+)", open(f"{base}/memory.stat").read(), re.M)
            anon = (int(m.group(1)) if m else 0) / (1024 ** 3)
            peak = int(open(f"{base}/memory.peak").read()) / (1024 ** 3)
            m = re.search(r"^oom_kill (\d+)", open(f"{base}/memory.events").read(), re.M)
            oom = int(m.group(1)) if m else 0
        except Exception:
            pass
        try:
            lim = int(limit) / (1024 ** 3)
        except ValueError:
            lim = 0
        out.append(f"{cont}={anon:.1f}/{lim:.0f}G peak={peak:.1f} oom={int(oom)} "
                   f"rst={restarts} {status}")
    return out


def runners():
    out = []
    for d in sorted(
        glob.glob("/var/lib/dpf/*/*backfill*")
        + glob.glob("/root/*_backfill")
        + glob.glob("/root/*_increment")
    ):
        name = (
            os.path.basename(os.path.dirname(d))
            if d.startswith("/var/lib/dpf/")
            else os.path.basename(d).replace("_backfill", "").replace("_increment", "")
        )
        try:
            alive = subprocess.run(["pgrep", "-f", f"{d}/driver.sh"],
                                   capture_output=True, text=True,
                                   timeout=10).stdout.strip()
        except Exception:
            alive = ""
        if not alive:
            continue
        last = ""
        sm = os.path.join(d, "status.md")
        if os.path.exists(sm):
            rows = [l.strip() for l in open(sm, errors="replace") if l.strip()]
            if rows:
                last = rows[-1][:150]
        out.append(f"{name}: {last}")
    return out or ["нет живых раннеров"]


def fbref_queue():
    """Растёт очередь дренажа или убывает — по status.md, без Trino."""
    for sm in ("/var/lib/dpf/fbref/history-backfill/status.md", "/root/fbref_history_backfill/status.md"):
        if os.path.exists(sm):
            text = open(sm, errors="replace").read()
            vals = re.findall(r"drain_left=(\d+)", text)
            if not vals:
                return ""
            tail = vals[-5:]
            last_fail = re.findall(r"consec_fails=(\d+)", text)
            fails = len(last_fail)
            cur = last_fail[-1] if last_fail else "?"
            return f"fbref drain_left: {' -> '.join(tail)} | consec_fails={cur} (всего отметок {fails})"
    return ""


def dag_runs():
    """Что происходило за последний час в каждом контуре."""
    out = []
    for label, cont in METADBS:
        sql = ("SELECT coalesce(state,'?')||':'||count(*) FROM dag_run "
               "WHERE start_date > now() - interval '1 hour' GROUP BY state")
        rows = [r.strip() for r in psq(cont, sql).splitlines() if r.strip()]
        running = psq(cont, "SELECT dag_id FROM dag_run WHERE state='running'")
        run_list = ",".join(r.strip() for r in running.splitlines() if r.strip())
        part = f"{label}[" + (" ".join(rows) if rows else "тихо")
        if run_list:
            part += f" | идёт: {run_list}"
        out.append(part + "]")
    return out


def green_lies():
    """Раны success с упавшими задачами внутри (#1053/#1029)."""
    sql = ("SELECT dr.dag_id||':'||count(*) FROM dag_run dr "
           "WHERE dr.state='success' AND dr.start_date > now() - interval '1 hour' "
           "AND EXISTS (SELECT 1 FROM task_instance ti WHERE ti.dag_id=dr.dag_id "
           "AND ti.run_id=dr.run_id AND ti.state IN ('failed','upstream_failed')) "
           "GROUP BY dr.dag_id")
    out = []
    for label, cont in METADBS:
        q = sql
        if cont == "whoscored-airflow-metadb":  # #1476: у WhoScored — только таски сбора
            q = sql.replace("ti.state IN", "ti.task_id IN ('discover_catalog','ingest_matches') AND ti.state IN")
        rows = [r.strip() for r in psq(cont, q).splitlines() if r.strip()]
        if rows:
            out.append(f"{label}: " + " ".join(rows))
    return out


def proxy():
    """#1060: потерянный учёт байтов = убитый ран + удержанный залог."""
    out = []
    for cont in PROXY_FILTERS:
        n = run(f"docker logs {cont} --since 1h 2>&1 | "
                "grep -c 'accounting is uncertain'", timeout=40)
        try:
            n = int(n.splitlines()[0].strip())
        except (ValueError, IndexError):
            continue
        if n:
            out.append(f"{cont}={n}")
    return out


def main():
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines = [f"### {now}", host_mem(), *containers()]
    q = fbref_queue()
    if q:
        lines.append(q)
    lines += dag_runs()
    gl = green_lies()
    lines.append("зелёное врёт: " + ("; ".join(gl) if gl else "нет"))
    px = proxy()
    lines.append("прокси потерянных аренд/час: " + ("; ".join(px) if px else "0"))
    lines.append("раннеры: " + " || ".join(runners()))
    disk = run("df -h / | tail -1 | awk '{print $4\" свободно (\"$5\" занято)\"}'", timeout=10)
    lines.append(f"диск: {disk}")

    block = "\n".join(lines)

    # журнал с историей
    with open(LOG, "a") as f:
        f.write(block + "\n\n")
    # обрезка по возрасту
    try:
        with open(LOG, encoding="utf-8") as f:
            kept = f.readlines()[-KEEP_LINES:]
        _atomic_write_text(LOG, "".join(kept))
    except Exception:
        pass

    # последний срез отдельно — чтобы читать одним взглядом
    _atomic_write_text(
        LATEST,
        "# Последний часовой срез платформы\n\n"
        "Собирается `/root/watchdog/hourly_state.py` (cron `5 * * * *`), "
        "история — в `hourly-state.log`.\nБез запросов к Trino: часовой сбор "
        "не должен нагружать хранилище.\n\n```\n" + block + "\n```\n",
    )

    if "--print" in sys.argv:
        print(block)


if __name__ == "__main__":
    main()
