#!/usr/bin/env python3
"""Сторож «зелёное, но пустое» (#1090): успешные прогоны без единой строки данных.

Решение грилинга 03.08: тревога после 3 пустых прогонов ПОДРЯД — мгновенный TG.
Одиночные пустые бывают штатно (участок без данных у источника) — не шумим.

Сигналы:
  * whoscored (раннер кампании): 3 последних завершённых рана в status.md
    с rows=0 при непустой очереди (queue.txt минус done.txt);
  * fbref (раннер дренажа): 4 подряд строки «RUN start (drain_left=N)» с одним
    и тем же N > 0 — три прогона не сдвинули очередь;
  * sofascore / fotmob / transfermarkt (контуры): 3 последних завершённых рана
    ingest-дага все success, а пульс-таблица bronze не свежела с начала серии.

Дедуп: одна тревога на серию (state-файл хранит сигнатуру серии).
Cron: */30 * * * *. Отправка: /root/.claude/hooks/tg-send.sh.
"""

import json
import os
import re
import subprocess
import tempfile
from pathlib import Path


def _atomic_write_text(target_path: Path, content: str) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", dir=str(target_path.parent), text=True)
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

TG_SEND = "/root/.claude/hooks/tg-send.sh"
TRINO = "/root/.claude/bin/trino-ro.sh"
STATE_PATH = Path("/root/watchdog/state/empty_runs_state.json")

WS_DIR = (
    Path("/var/lib/dpf/whoscored/history-backfill-legacy")
    if Path("/var/lib/dpf/whoscored/history-backfill-legacy").is_dir()
    else Path("/root/whoscored_history_backfill")
)
FBREF_STATUS = (
    Path("/var/lib/dpf/fbref/history-backfill/status.md")
    if Path("/var/lib/dpf/fbref/history-backfill/status.md").is_file()
    else Path("/root/fbref_history_backfill/status.md")
)

# (метка, контейнер метабазы, ingest-даг, пульс-таблица bronze[, колонка времени])
# #1389: TM пишет native v2 — пульс = манифест закрытого скоупа (iceberg.ops), не legacy.
CONTOURS = [
    ("sofascore", "sofascore-airflow-metadb", "dag_ingest_sofascore",
     "\"sofascore_events$snapshots\"", "committed_at WHERE operation IN ('append', 'overwrite')"),
    ("fotmob", "fotmob-airflow-metadb", "dag_ingest_fotmob",
     "fotmob_match_payloads_current"),
    ("transfermarkt", "transfermarkt-airflow-metadb", "dag_ingest_transfermarkt",
     "ops.transfermarkt_scope_manifest_v2", "committed_at"),
]


def run(cmd, timeout=120):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True,
                           timeout=timeout)
        return r.stdout.strip()
    except subprocess.TimeoutExpired:
        return ""


def check_whoscored():
    status = WS_DIR / "status.md"
    if not status.exists():
        return None
    done_lines = [l for l in status.read_text().splitlines()
                  if re.search(r"ран \d+ → dag=", l)]
    last3 = done_lines[-3:]
    if len(last3) < 3:
        return None
    rows = [re.search(r"rows=(\d+)", l) for l in last3]
    if not all(r and r.group(1) == "0" for r in rows):
        return None
    try:
        queue = len((WS_DIR / "queue.txt").read_text().splitlines())
        done = len((WS_DIR / "state/done.txt").read_text().splitlines())
    except OSError:
        queue, done = 1, 0
    if queue - done <= 0:
        return None
    return ("whoscored", last3[-1][:19],
            f"whoscored: 3 прогона подряд rows=0 при очереди "
            f"{queue - done} — конвейер крутится вхолостую")


def check_fbref():
    if not FBREF_STATUS.exists():
        return None
    starts = [re.search(r"drain_left=(\d+)", l)
              for l in FBREF_STATUS.read_text().splitlines()
              if "RUN start" in l]
    vals = [int(m.group(1)) for m in starts if m]
    if len(vals) < 4:
        return None
    tail = vals[-4:]
    if len(set(tail)) == 1 and tail[0] > 0:
        return ("fbref", f"drain={tail[0]}x4",
                f"fbref: 3 прогона подряд не сдвинули дренаж "
                f"(drain_left={tail[0]}) — конвейер крутится вхолостую")
    return None


def check_contour(label, metadb, dag_id, table, column="_ingested_at"):
    sql = ("SELECT run_id, state, start_date FROM dag_run "
           f"WHERE dag_id='{dag_id}' AND state IN ('success','failed') "
           "ORDER BY start_date DESC LIMIT 3;")
    out = run(f"docker exec {metadb} psql -U airflow -d airflow -tAc \"{sql}\"",
              timeout=40)
    runs = [l.split("|") for l in out.splitlines() if "|" in l]
    if len(runs) < 3 or not all(r[1] == "success" for r in runs):
        return None
    series_start = runs[-1][2][:19]  # старт самого раннего рана серии
    relation = table if "." in table else f"bronze.{table}"
    fresh = run(f'{TRINO} "SELECT cast(max({column}) as varchar) '
                f'FROM iceberg.{relation}"', timeout=180)
    ts = ""
    for line in fresh.splitlines():
        m = re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}", line)
        if m:
            ts = line.strip().strip('"')
            break
    if not ts or ts[:19] >= series_start:
        return None
    return (label, runs[0][0],
            f"{label}: 3 успешных рана {dag_id} подряд, но {table} "
            f"не свежела с {series_start} (max={ts[:19]}) — успех без строк")


def main():
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    state = {}
    if STATE_PATH.exists():
        try:
            state = json.loads(STATE_PATH.read_text())
        except (ValueError, OSError):
            state = {}
    alerts = []
    findings = [check_whoscored(), check_fbref()]
    for args in CONTOURS:
        findings.append(check_contour(*args))
    for f in findings:
        if not f:
            continue
        label, signature, msg = f
        if state.get(label) == signature:
            continue  # уже алертили эту серию
        state[label] = signature
        alerts.append(msg)
    # серия кончилась — забываем, чтобы следующая алертила заново
    active = {f[0] for f in findings if f}
    state = {k: v for k, v in state.items() if k in active}
    _atomic_write_text(STATE_PATH, json.dumps(state, ensure_ascii=False))
    for msg in alerts:
        subprocess.run([TG_SEND, f"🕳 {msg}"], timeout=30)
    print(f"empty_runs_watch: alerts={len(alerts)} active={sorted(active)}")


if __name__ == "__main__":
    main()
