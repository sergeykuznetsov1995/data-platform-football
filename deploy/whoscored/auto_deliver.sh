#!/usr/bin/env bash
# Автомат доставки контура WhoScored (#1473): ставит origin/master в дерево изолированного
# контура ($RUNTIME/src, git worktree, detached), копирует два DAG и .airflowignore в
# $RUNTIME/dags, проверяет импорт и перечитывание, а приёмку делает первым завершённым
# прогоном ежедневника после доставки. Провал — откат на прежний SHA и Telegram.
#
# Ставится КОПИЕЙ (README): /usr/local/libexec/whoscored/auto_deliver.sh. Из $CODE_DIR/src НЕ запускается —
# это worktree, checkout подменил бы скрипт посреди работы.
# Режимы: без аргумента — cron-тик; --check — все проверки без единой записи;
# --rollback [sha] — на указанный SHA (по умолчанию — прежний принятый) тем же порядком.
# Cron: 15 * * * * (каждый час — приёмка висящей доставки; доставка — в любой час, когда контур свободен
# и до прогона по расписанию есть запас — гриль 29.10; раньше — окно 02:00–05:00 UTC).
# shellcheck disable=SC2086  # $WS_PATHS намеренно режется на слова (список путей git)
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set -u -o pipefail
export GIT_OPTIONAL_LOCKS=0   # git status не освежает индекс: --check не пишет даже в .git

RUNTIME="${WHOSCORED_STATE_DIR:-${WHOSCORED_RUNTIME_DIR:-/var/lib/dpf/whoscored}}"
CODE_DIR="${WHOSCORED_CODE_DIR:-${WHOSCORED_RUNTIME_DIR:-/opt/whoscored}}"
SRC="$CODE_DIR/src"
DAGS_DIR="$CODE_DIR/dags"
STATE="${STATE:-/root/watchdog/state}"
OUT="${OUT:-/var/lib/dpf/whoscored/deliveries}"
METADB="${METADB:-whoscored-airflow-metadb}"
SCHED="${SCHED:-whoscored-airflow-scheduler}"
COMPOSE_PROJECT=whoscored-airflow
COMPOSE_ENV_FILE="${WHOSCORED_COMPOSE_ENV_FILE:-/root/data-platform-football/.env}"
TG_ENV="${TG_ENV:-$HOME/.claude/telegram.env}"
HISTORY_PAT="${HISTORY_PAT:-whoscored_history_backfil[l]/driver}"
REREAD_TRIES=30                      # × 20 с = 10 мин на перечитывание DAG
MODE="${1:-night}"
SELF=$(readlink -f "${BASH_SOURCE[0]}")

DAG_FILES="dag_ingest_whoscored.py dag_backfill_whoscored.py"
DAG_IDS="'dag_ingest_whoscored','dag_backfill_whoscored'"
# Пути, изменение которых — повод доставлять (DAG импортируют dags/utils; раннер — scrapers/*).
WS_PATHS="scrapers/whoscored scrapers/base scrapers/utils scrapers/__init__.py dags/utils dags/dag_ingest_whoscored.py dags/dag_backfill_whoscored.py dags/scripts configs/medallion deploy/whoscored"
AF_COMPOSE=deploy/whoscored/airflow.compose.yaml
GW_COMPOSE=deploy/whoscored/gw.compose.yaml

ACCEPTED="$STATE/whoscored-accepted"            # SHA, который сейчас в бою и принят
ACCEPTED_PREV="$STATE/whoscored-accepted-prev"  # прежний принятый — цель --rollback без аргумента
INFLIGHT="$STATE/whoscored-inflight"            # доставка идёт или ждёт приёмки прогоном
REJECTED="$STATE/whoscored-rejected"            # SHA master, откаченный — повторно не ставим
OFF="$STATE/whoscored-auto-deliver.off"         # выключатель: ставит человек или сам автомат
NEEDS_OWNER_FILE="$STATE/whoscored-needs-owner.json"  # удержанный NEEDS_OWNER вердикт для сводки
APPROVED_TARGET_FILE="$STATE/whoscored-approved-target"  # однократное одобрение владельца для NEEDS_OWNER SHA
LOCK="$STATE/whoscored-deliver.lock"
DAY=$(date -u +%Y%m%d)
TS=$(date -u +%Y%m%dT%H%M%SZ)
LOG="$OUT/auto_deliver.log"
SHA=""
CHECK=0; [ "$MODE" = --check ] && CHECK=1

# --- приёмка прогона ежедневника: актуальный 5-задачный DAG (включая validate_data,
# validate_bronze_freshness и ingest_stages) и legacy-форма до #1474 с validate_data.
tasks_ok() {
  case "$1" in
    "discover_catalog=success ingest_matches=success ingest_stages=success validate_bronze_freshness=success validate_data=success" | \
    "discover_catalog=success ingest_daily=success validate_data=success") return 0 ;;
  esac
  return 1
}

# --- вывод: в --check ничего не пишется на диск (ни лог, ни журнал, ни замок)
log() { echo "$*"; [ "$CHECK" = 1 ] || echo "$(date -u +%FT%TZ) [$MODE] $*" >> "$LOG"; }
journal() { [ "$CHECK" = 1 ] || echo "$(date -u +%FT%TZ) mode=$MODE sha=${SHA:0:12} $*" >> "$OUT/journal.log"; }
tg() {
  local text="$1" resp
  if [ "$CHECK" = 1 ]; then log "(--check: в Telegram не шлём) $text"; return 0; fi
  if [ ! -f "$TG_ENV" ]; then log "АЛЕРТ НЕ ДОСТАВЛЕН (нет $TG_ENV): $text"; return 1; fi
  # shellcheck disable=SC1090
  . "$TG_ENV"
  resp=$(curl -s --max-time 15 "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN:-}/sendMessage" \
    -d chat_id="${TELEGRAM_CHAT_ID:-}" --data-urlencode text="$text" 2>/dev/null)
  case "$resp" in *'"ok":true'*) return 0 ;; esac
  log "АЛЕРТ НЕ ДОСТАВЛЕН (ответ: $(printf '%s' "$resp" | head -c 200)): $text"
  return 1
}
stop() { log "СТОП: $1"; tg "⛔ WhoScored: $1"; journal "стоп: $1"; exit 1; }
q() { docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null; }
g() { git -C "$SRC" "$@"; }
is_sha() { [[ "${1:-}" =~ ^[0-9a-f]{40}$ ]] && g cat-file -e "$1^{commit}" 2>/dev/null; }
put() { echo "$2" > "$1.tmp" && mv -f "$1.tmp" "$1"; }   # атомарная запись маркера
iget() { sed -n "s/^$1=//p" "$INFLIGHT" 2>/dev/null | head -1; }

# Строки bronze, записанные после момента $1 (1 аргумент) или в окне [$1, $2] (2 аргумента)
# (время метабазы, UTC; _ingested_at — UTC без зоны): «матчи события манифест»; при ошибке —
# ненулевой код и безопасная диагностика. Приёмка — по матчам/событиям, манифест только в отчёт.
measure() {
  if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "measure: invalid timestamp window" >&2
    return 1
  fi
  if [ "$#" -eq 2 ] && [ -z "$2" ]; then
    echo "measure: invalid timestamp window" >&2
    return 1
  fi
  local end_arg=""
  [ "$#" -eq 2 ] && end_arg="$2"
  python3 - "$1" "$SCHED" "$end_arg" <<'PYMEASURE'
import csv
from datetime import datetime, timezone
import io
import re
import shutil
import subprocess
import sys


def fail(message):
    print("measure: " + message, file=sys.stderr)
    sys.exit(1)


TS_RE = r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3])(?::?[0-5][0-9])?)?"


def parse_ts(raw):
    if not re.fullmatch(TS_RE, raw):
        fail("invalid timestamp")
    try:
        normalized = re.sub(r"([+-][0-2][0-9])$", r"\1:00", raw.replace("Z", "+00:00"))
        at = datetime.fromisoformat(normalized)
        if at.tzinfo is not None:
            at = at.astimezone(timezone.utc).replace(tzinfo=None)
        return at
    except ValueError:
        fail("invalid timestamp")


if len(sys.argv) not in (3, 4):
    fail("invalid timestamp window")
raw_start, scheduler = sys.argv[1], sys.argv[2]
raw_end = sys.argv[3] if len(sys.argv) == 4 else ""
start_at = parse_ts(raw_start)
start_ts = start_at.isoformat(sep=" ", timespec="microseconds")
end_ts = ""
if raw_end:
    end_at = parse_ts(raw_end)
    if end_at < start_at:
        fail("invalid timestamp window")
    end_ts = end_at.isoformat(sep=" ", timespec="microseconds")

if not shutil.which("docker"):
    fail("docker executable missing")
command = ["docker", "exec", "-i", "-e", "PYTHONPATH=/opt/whoscored-src",
           scheduler, "python", "-B", "-", start_ts]
if end_ts:
    command.append(end_ts)
program = r"""
import signal
import sys
from datetime import datetime

# docker client timeout alone does not stop a running exec process.
def expired(*_):
    raise SystemExit(124)
signal.signal(signal.SIGALRM, expired)
signal.alarm(55)
try:
    start_at = datetime.fromisoformat(sys.argv[1])
    start_ts = start_at.isoformat(sep=" ", timespec="microseconds")
    if len(sys.argv) >= 3 and sys.argv[2]:
        end_at = datetime.fromisoformat(sys.argv[2])
        if end_at < start_at:
            raise ValueError("invalid timestamp window")
        end_ts = end_at.isoformat(sep=" ", timespec="microseconds")
        predicate = (
            " where _ingested_at >= timestamp '" + start_ts + "'"
            + " and _ingested_at <= timestamp '" + end_ts + "'"
        )
    else:
        predicate = " where _ingested_at > timestamp '" + start_ts + "'"
    from scrapers.whoscored.trino import WhoScoredTrinoManager
    with WhoScoredTrinoManager(
        session_properties={"enable_dynamic_filtering": "false"}, query_max_run_seconds=50,
    ) as manager:
        rows = manager.execute_query("select " + ", ".join(
            "(select count(*) from iceberg.bronze." + table + predicate + ")"
            for table in ("whoscored_matches", "whoscored_events", "whoscored_match_ingest_manifest")
        ))
        if len(rows) != 1 or len(rows[0]) != 3 or any(type(v) is not int or v < 0 for v in rows[0]):
            raise ValueError("invalid counts")
        print(",".join(str(v) for v in rows[0]))
except Exception:
    sys.exit(1)
"""
try:
    result = subprocess.run(command, input=program, text=True, capture_output=True, timeout=60, check=False)
except FileNotFoundError:
    fail("docker executable missing")
except subprocess.TimeoutExpired:
    fail("query timeout")
except OSError:
    fail("query executable failed")
if result.returncode != 0:
    fail("query timeout" if result.returncode == 124 else "query execution failed")
try:
    rows = list(csv.reader(io.StringIO(result.stdout), strict=True))
except csv.Error:
    fail("invalid query result")
if len(rows) != 1 or len(rows[0]) != 3 or any(not re.fullmatch(r"[0-9]+", v) for v in rows[0]):
    fail("invalid query result")
print(" ".join(str(int(v)) for v in rows[0]))
PYMEASURE
}

# Причина не трогать бой сейчас (пусто — можно). Cooldown истории не считается работой.
# Гриль 29.10: доставка в любой час, когда контур свободен. Вместо окна по часам — запас до ближайшего
# запуска сбора по расписанию Airflow (dag.next_dagrun_create_after; DAG без расписания и на паузе не считаются).
NEXT_RUN_MARGIN=${NEXT_RUN_MARGIN:-1800}   # секунд; хватает на доставку, перечитывание DAG и откат
next_run_reason() {
  local nxt left
  nxt=$(q "select coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) from dag where dag_id in ($DAG_IDS) and not is_paused")
  [ -n "$nxt" ] || { echo "метабаза не ответила (next_dagrun)"; return; }
  [ "$nxt" = 0 ] && return
  left=$(( nxt - $(date -u +%s) ))
  [ "$left" -ge "$NEXT_RUN_MARGIN" ] || echo "до запуска сбора по расписанию $((left/60)) мин (< $((NEXT_RUN_MARGIN/60))) — доставка после прогона"
}
busy_reason() {
  local counts other history
  counts=$(q "select
    count(*) filter (where dr.dag_id <> 'dag_backfill_whoscored'),
    count(*) filter (where dr.dag_id = 'dag_backfill_whoscored' and exists (
      select 1 from task_instance ti where ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
      and ti.task_id in ('run_backfill_chunk','finalize_chunk')
      and ti.state in ('running','queued','scheduled','up_for_retry')))
    from dag_run dr where dr.state in ('running','queued')") \
    || { echo "контур занят: метабаза не ответила"; return; }
  [[ "$counts" =~ ^[0-9]+\|[0-9]+$ ]] \
    || { echo "контур занят: некорректный ответ метабазы '${counts}'"; return; }
  other=${counts%|*}; history=${counts#*|}
  if [ "$other" != 0 ]; then echo "контур занят: dag_run running/queued = '$other'"
  elif pgrep -f "$HISTORY_PAT" >/dev/null; then echo "контур занят: жив драйвер истории"
  elif [ "$history" != 0 ]; then echo "контур занят: проход истории"
  else next_run_reason
  fi
}

# Законное состояние боя: HEAD == $1, дерево чистое, копии DAG = файлам дерева.
# С $2 (прерванная доставка/откат): HEAD == $1 или $2, копии не сверяются — их перепишет откат.
illegal_reason() {
  local head f
  head=$(g rev-parse HEAD 2>/dev/null)
  [ "$head" = "$1" ] || { [ -n "${2:-}" ] && [ "$head" = "$2" ]; } \
    || { echo "HEAD дерева ${head:0:12} ≠ ожидаемому ${1:0:12}${2:+ / ${2:0:12}}"; return; }
  [ -z "$(g status --porcelain 2>/dev/null)" ] || { echo "в дереве незакоммиченные правки"; return; }
  [ -n "${2:-}" ] && return
  for f in $DAG_FILES; do
    cmp -s "$SRC/dags/$f" "$DAGS_DIR/$f" || { echo "копия $DAGS_DIR/$f ≠ дереву"; return; }
  done
}
# Спасённый патч: правки отслеживаемых файлов, список неотслеживаемых, расхождения копий DAG.
rescue() {
  local p="$OUT/rescued-$TS.patch" f
  { g diff HEAD; echo "# untracked:"; g status --porcelain | sed -n 's/^?? /#   /p'
    for f in $DAG_FILES; do diff -u "$SRC/dags/$f" "$DAGS_DIR/$f"; done; } > "$p" 2>&1
  echo "$p"
}

# Ставит $1 (цель) поверх $2 (что стоит сейчас): checkout → копии DAG → import-check →
# рестарт scheduler при смене dags/utils (compose пересоздаётся только при allow_recreate=1,
# т.е. на откате) → ждём перечитывания. 0 — успех, иначе REASON.
deploy_to() {
  local to="$1" from="$2" allow_recreate="${3:-0}" f cut i r ok restart="" up=""
  REASON=""
  if [ -n "$(g status --porcelain)" ]; then
    log "  дерево грязное перед checkout — патч $(rescue)"
  fi
  g checkout -q -f --detach "$to" && [ "$(g rev-parse HEAD)" = "$to" ] || { REASON="checkout ${to:0:12}"; return 1; }
  for f in $DAG_FILES; do
    cp "$SRC/dags/$f" "$DAGS_DIR/.$f.tmp" && mv -f "$DAGS_DIR/.$f.tmp" "$DAGS_DIR/$f" \
      && cmp -s "$SRC/dags/$f" "$DAGS_DIR/$f" || { REASON="копия $f"; return 1; }
  done
  if [ -f "$SRC/deploy/whoscored/.airflowignore" ]; then
    cp "$SRC/deploy/whoscored/.airflowignore" "$DAGS_DIR/.airflowignore.tmp" \
      && mv -f "$DAGS_DIR/.airflowignore.tmp" "$DAGS_DIR/.airflowignore" || { REASON="копия .airflowignore"; return 1; }
  fi
  if [ -d "${CODE_DIR:-}/releases" ] || [ "${CODE_DIR:-}" = "/opt/whoscored" ]; then
    mkdir -p "$CODE_DIR/releases"
    ln -sfn "../src" "$CODE_DIR/releases/.current.tmp" && mv -Tf "$CODE_DIR/releases/.current.tmp" "$CODE_DIR/releases/current"
    put "$CODE_DIR/releases/current-sha" "$to" || { REASON="запись current-sha"; return 1; }
  fi
  log "  дерево и копии DAG = ${to:0:12}"
  g diff --quiet "$from" "$to" -- dags/utils || restart=1
  g diff --quiet "$from" "$to" -- "$AF_COMPOSE" || up=1
  # Контейнер приводится к конфигурации цели ДО import-check только при откате (allow_recreate=1).
  # Автоматическое пересоздание на прямой доставке запрещено контрактом автодоставки.
  if [ -n "$up" ] && [ "$allow_recreate" != 1 ]; then
    REASON="изменён $AF_COMPOSE (пересоздание контейнера автоматом запрещено)"
    return 1
  elif [ -n "$up" ] && [ -f "$SRC/$AF_COMPOSE" ]; then
    log "  изменён $AF_COMPOSE — пересоздаю только airflow-scheduler (allow_recreate=1)"
    WHOSCORED_CODE_DIR="$CODE_DIR" WHOSCORED_STATE_DIR="$RUNTIME" \
      docker compose -p "$COMPOSE_PROJECT" -f "$SRC/$AF_COMPOSE" --env-file "$COMPOSE_ENV_FILE" \
      up -d --no-deps --force-recreate airflow-scheduler >> "$LOG" 2>&1 || { REASON="compose up airflow-scheduler"; return 1; }
    restart=""
  elif [ -n "$up" ]; then
    log "  в ${to:0:12} нет $AF_COMPOSE — только рестарт (compose — руками)"; restart=1
  fi
  if [ "$(docker inspect -f '{{.State.Running}}' "$SCHED" 2>/dev/null)" != true ]; then
    log "  $SCHED не запущен — рестарт до import-check"
    docker restart "$SCHED" >> "$LOG" 2>&1 || { REASON="рестарт $SCHED"; return 1; }
    restart=""
  fi
  timeout 300 docker exec -w /opt/airflow/dags -e PYTHONDONTWRITEBYTECODE=1 "$SCHED" \
    python -c 'import dag_ingest_whoscored, dag_backfill_whoscored' >> "$LOG" 2>&1 \
    || { REASON="import-check в $SCHED"; return 1; }
  log "  import-check пройден"
  if [ -n "$restart" ]; then
    log "  изменены dags/utils — рестарт $SCHED"
    docker restart "$SCHED" >> "$LOG" 2>&1 || { REASON="рестарт $SCHED"; return 1; }
  fi
  g diff --quiet "$from" "$to" -- "$GW_COMPOSE" \
    || tg "ℹ️ WhoScored: в ${to:0:7} изменён $GW_COMPOSE — whoscored_flaresolverr пересоздаётся руками (README)"
  # Метка — время метабазы ПОСЛЕ записи; +60 с больше таймаута разбора файла: разбор,
  # начатый до записи, не засчитывается. airflow CLI не используем — он строит свой DagBag с диска.
  cut=$(q "select now()"); [ -n "$cut" ] || { REASON="метабаза не отвечает (now())"; return 1; }
  REASON="DAG не перечитаны за $((REREAD_TRIES * 20 / 60)) мин"
  for i in $(seq 1 "$REREAD_TRIES"); do
    sleep 20
    ok=1
    r=$(q "select count(*) from dag where dag_id in ($DAG_IDS) and has_import_errors = false and last_parsed_time > timestamptz '$cut' + interval '60 seconds'")
    [ "$r" = "2" ] || { ok=0; REASON="перечитаны без ошибок $r из 2 DAG (после $cut)"; }
    r=$(q "select count(*) from import_error")
    [ "$r" = "0" ] || { ok=0; REASON="import_error = '${r:-нет ответа}'"; }
    [ "$ok" = 1 ] && { log "  DAG перечитаны без ошибок (после $cut, попытка $i)"; DELIVERED_AT="$cut"; return 0; }
  done
  return 1
}

# Проверка зелёного GitHub CI на целевом $SHA (0 — зелёный или не-GitHub remote;
# 11 — красный; 12 — ещё идёт или API недоступен). Причина пишется в CI_REASON.
check_github_ci() {
  local gh_repo="${WHOSCORED_GITHUB_REPO:-}" remote_url="" api_out="" parse_rc=0
  CI_REASON=""
  if [ -z "$gh_repo" ]; then
    remote_url=$(g remote get-url origin 2>/dev/null || true)
    remote_url="${remote_url%/}"
    remote_url="${remote_url%.git}"
    remote_url="${remote_url%/}"
    if [[ "$remote_url" =~ github\.com[:/]([^/]+/[^/]+)$ ]]; then
      gh_repo="${BASH_REMATCH[1]}"
    else
      return 0
    fi
  fi
  if ! command -v gh >/dev/null 2>&1; then
    CI_REASON="gh CLI не найден"
    return 12
  fi
  if ! api_out=$(timeout 20 gh api "repos/$gh_repo/commits/$SHA/check-runs?filter=latest&per_page=100" 2>/dev/null); then
    CI_REASON="GitHub API недоступен для $gh_repo"
    return 12
  fi
  CI_REASON=$(printf '%s' "$api_out" | python3 -I -c '
import json, sys
BAD = {"failure", "timed_out", "cancelled", "action_required", "startup_failure"}
try:
    data = json.load(sys.stdin)
except Exception:
    print("некорректный ответ GitHub API")
    sys.exit(12)
runs = data.get("check_runs")
if not isinstance(runs, list):
    print("нет check_runs в ответе GitHub API")
    sys.exit(12)
total_count = data.get("total_count")
if isinstance(total_count, int) and not isinstance(total_count, bool) and total_count > len(runs):
    print("ответ check_runs неполный (пагинация)")
    sys.exit(12)
latest = {}
for r in runs:
    if not isinstance(r, dict):
        continue
    app = r.get("app")
    app_id = app.get("id") if isinstance(app, dict) else None
    key = (app_id, str(r.get("name") or "?"))
    rank = (int(r.get("id") or 0), str(r.get("started_at") or ""))
    prev = latest.get(key)
    if prev is None or rank >= prev[0]:
        latest[key] = (rank, r)
latest_runs = [pair[1] for pair in latest.values()]
failed = sorted({
    str(r.get("name") or "?")
    for r in latest_runs
    if r.get("status") == "completed" and r.get("conclusion") in BAD
})
if failed:
    print("красные проверки: " + ", ".join(failed))
    sys.exit(11)
unit_ok = any(
    r.get("name") == "unit-suite"
    and r.get("status") == "completed"
    and r.get("conclusion") == "success"
    for r in latest_runs
)
if not unit_ok:
    print("unit-suite ещё не завершён успехом")
    sys.exit(12)
pending = sorted({
    str(r.get("name") or "?")
    for r in latest_runs
    if r.get("name") != "nightly-unit-suite" and r.get("status") != "completed"
})
if pending:
    print("в работе: " + ", ".join(pending))
    sys.exit(12)
' 2>/dev/null) || parse_rc=$?
  return "$parse_rc"
}

# Классификация Safe Auto-Deliver ($ACC..$SHA): 0 — AUTO_SAFE / NO_SOURCE_CHANGES,
# 10 — NEEDS_OWNER (пишет GUARD_JSON и GUARD_REASONS), 2 — ошибка (fail-closed).
run_safe_guard() {
  local self_dir guard_script="" wrapper_out="" rc=0
  GUARD_JSON=""
  GUARD_REASONS=""
  self_dir=$(dirname "$SELF")
  if [ -n "${WHOSCORED_SAFE_GUARD:-}" ]; then
    if [ ! -f "$WHOSCORED_SAFE_GUARD" ]; then
      GUARD_REASONS="WHOSCORED_SAFE_GUARD не найден: $WHOSCORED_SAFE_GUARD"
      return 2
    fi
    guard_script="$WHOSCORED_SAFE_GUARD"
  elif [ -f "$self_dir/safe_auto_deliver_guard.py" ]; then
    guard_script="$self_dir/safe_auto_deliver_guard.py"
  elif [ -f "$SRC/deploy/whoscored/safe_auto_deliver_guard.py" ]; then
    guard_script="$SRC/deploy/whoscored/safe_auto_deliver_guard.py"
  else
    GUARD_REASONS="safe_auto_deliver_guard.py не найден ни рядом с автоматом, ни в $SRC"
    return 2
  fi
  wrapper_out=$(python3 -I -c '
import json, subprocess, sys
script, repo, prod_sha, target_sha = sys.argv[1:5]
try:
    proc = subprocess.run(
        [sys.executable, script, "--repo", repo, "--prod-sha", prod_sha, "--target-sha", target_sha, "--json"],
        capture_output=True, text=True, check=False, timeout=30,
    )
    print(json.dumps({"rc": proc.returncode, "out": proc.stdout, "err": proc.stderr[:300]}, ensure_ascii=False))
except Exception as exc:
    print(json.dumps({"rc": 2, "out": "", "err": f"{type(exc).__name__}: {exc}"[:300]}, ensure_ascii=False))
' "$guard_script" "$SRC" "$ACC" "$SHA") || {
    GUARD_REASONS="не удалось запустить wrapper для safe_auto_deliver_guard"
    return 2
  }
  rc=$(printf '%s' "$wrapper_out" | python3 -I -c 'import json,sys; print(int(json.load(sys.stdin)["rc"]))' 2>/dev/null) || {
    GUARD_REASONS="некорректный ответ wrapper safe_auto_deliver_guard"
    return 2
  }
  GUARD_JSON=$(printf '%s' "$wrapper_out" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["out"], end="")' 2>/dev/null) || GUARD_JSON=""
  if [ "$rc" -eq 10 ]; then
    GUARD_REASONS=$(printf '%s' "$GUARD_JSON" | python3 -I -c '
import json, sys
try:
    d = json.load(sys.stdin)
    print("; ".join(str(x) for x in d.get("owner_reasons") or [])[:400])
except Exception:
    print("см. whoscored-needs-owner.json")
' 2>/dev/null)
    [ -n "$GUARD_REASONS" ] || GUARD_REASONS="см. whoscored-needs-owner.json"
  elif [ "$rc" -ne 0 ]; then
    GUARD_REASONS=$(printf '%s' "$wrapper_out" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["err"].replace("\n", " "))' 2>/dev/null)
  fi
  return "$rc"
}

# Откат на $1 с причиной $2 (текущий HEAD — непринятый $3). Успех — 🔴 и REJECTED; провал — 🆘 и .off.
auto_rollback() {
  local to="$1" why="$2" bad="$3"
  log "откат на ${to:0:12}: $why"
  if deploy_to "$to" "$bad" 1; then
    put "$REJECTED" "$bad"; put "$ACCEPTED" "$to"; rm -f "$INFLIGHT"
    journal "отклонено ${bad:0:12} ($why), откачено на ${to:0:12}"
    tg "🔴 WhoScored: доставка ${bad:0:7} отклонена ($why), откачено на ${to:0:7}, DAG перечитаны"
    exit 1
  fi
  touch "$OFF"; journal "отклонено ($why), откат НЕ подтверждён ($REASON), выключатель поставлен"
  tg "🆘 WhoScored: доставка ${bad:0:7} отклонена ($why), откат на ${to:0:7} НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
  exit 2
}

# --- запуск из дерева контура запрещён
case "$SELF" in "$(readlink -f "$SRC")"/*) echo "запуск из $SRC запрещён: поставь копию (README)"; exit 2 ;; esac
case "$MODE" in night|--check|--rollback) ;; *) echo "режимы: (без аргумента) | --check | --rollback [sha]"; exit 2 ;; esac
if [ "$CHECK" = 0 ]; then
  mkdir -p "$STATE" "$OUT"
  exec 9>"$LOCK"
  flock -n 9 || { log "другой запуск держит замок — выход"; exit 0; }
fi
ACC=$(cat "$ACCEPTED" 2>/dev/null)

# --- ручной откат
if [ "$MODE" = --rollback ]; then
  CUR=$(g rev-parse HEAD)
  ALT=""
  if [ -f "$INFLIGHT" ]; then EXPECT=$(iget sha); DEF=$(iget prev); [ "$(iget phase)" = delivered ] || ALT=$DEF
  else EXPECT=$ACC; DEF=$(cat "$ACCEPTED_PREV" 2>/dev/null); fi
  SHA=$(g rev-parse --verify -q "${2:-$DEF}^{commit}") || stop "--rollback: нет коммита '${2:-$DEF}'"
  WHY=$(illegal_reason "$EXPECT" "$ALT"); [ -z "$WHY" ] || stop "--rollback: бой в незаконном состоянии ($WHY) — руками"
  BUSY=$(busy_reason); [ -z "$BUSY" ] || stop "--rollback не выполнен: $BUSY"
  put "$INFLIGHT" "phase=rollback
sha=$SHA
prev=$CUR" || stop "--rollback: не записан $INFLIGHT — бой не тронут"
  if deploy_to "$SHA" "$CUR" 1; then
    put "$ACCEPTED_PREV" "$CUR"; put "$ACCEPTED" "$SHA"; rm -f "$INFLIGHT"
    MASTER=$(g rev-parse origin/master)
    if [ "$SHA" = "$MASTER" ]; then rm -f "$REJECTED"; else put "$REJECTED" "$MASTER"; fi
    journal "ручной откат ${CUR:0:12} → ${SHA:0:12} принят"
    tg "↩️ WhoScored: ручной откат ${CUR:0:7} → ${SHA:0:7}, DAG перечитаны без ошибок"
    exit 0
  fi
  touch "$OFF"; journal "ручной откат на ${SHA:0:12} НЕ подтверждён ($REASON), выключатель поставлен"
  tg "🆘 WhoScored: ручной откат на ${SHA:0:7} НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
  exit 2
fi

# --- выключатель
if [ -f "$OFF" ]; then
  [ "$CHECK" = 1 ] && log "заметка: стоит выключатель $OFF" || { log "выключатель $OFF — выход"; exit 0; }
fi

# --- два законных состояния дерева: принятый SHA или SHA висящей доставки, оба чистые
ALT=""
if [ -f "$INFLIGHT" ]; then EXPECT=$(iget sha); [ "$(iget phase)" = delivered ] || ALT=$(iget prev); else
  # выключатель — иначе cron-тик слал бы алерт каждый час
  is_sha "$ACC" || { [ "$CHECK" = 1 ] || touch "$OFF"
    stop "автомат не знает базы: $ACCEPTED пуст/не SHA/нет такого коммита — посей руками (README); автомат выключен"; }
  EXPECT=$ACC
fi
WHY=$(illegal_reason "$EXPECT" "$ALT")
if [ -n "$WHY" ]; then
  [ "$CHECK" = 1 ] && stop "бой в незаконном состоянии: $WHY (--check: патч и выключатель не ставлю)"
  P=$(rescue); touch "$OFF"; journal "незаконное состояние: $WHY; патч $P; выключатель"
  tg "🆘 WhoScored: бой в незаконном состоянии ($WHY) — НУЖНЫ РУКИ; патч $P, автомат выключен ($OFF)"
  exit 1
fi

# --- висящая доставка: прерванная — откат; доставленная — приёмка первым завершённым прогоном
if [ -f "$INFLIGHT" ]; then
  SHA=$(iget sha); PREV=$(iget prev); PHASE=$(iget phase); AT=$(iget at)
  AFTER=$(iget after); AFTER=${AFTER:-$AT}   # прогоны до AFTER уже разобраны (нулевой прирост)
  if [ "$PHASE" = rollback ]; then
    [ "$CHECK" = 1 ] && stop "ручной откат на ${SHA:0:12} прерван — руками (--rollback повторно)"
    touch "$OFF"; journal "ручной откат прерван, выключатель"
    tg "🆘 WhoScored: ручной откат на ${SHA:0:7} прерван — НУЖНЫ РУКИ (повтори --rollback); автомат выключен ($OFF)"
    exit 2
  fi
  if [ "$PHASE" != delivered ]; then
    [ "$CHECK" = 1 ] && { log "заметка: доставка ${SHA:0:12} прервана на фазе '$PHASE' — cron-тик откатит на ${PREV:0:12}"; exit 0; }
    BUSY=$(busy_reason); [ -z "$BUSY" ] || { log "прерванная доставка, откат ждёт: $BUSY"; exit 0; }
    auto_rollback "$PREV" "автомат прерван на фазе '$PHASE'" "$SHA"
  fi
  RUN=$(q "select run_id || '|' || state from dag_run where dag_id='dag_ingest_whoscored' and start_date > timestamptz '$AFTER' order by start_date limit 1")
  if [ -z "$RUN" ] || [[ "$RUN" != *"|success" && "$RUN" != *"|failed" ]]; then
    log "доставка ${SHA:0:12} ждёт приёмки: прогон после $AFTER ${RUN:-ещё не стартовал}"
    AGE=$(q "select extract(epoch from now() - timestamptz '$AT')::int / 3600")
    R="$STATE/whoscored-inflight-reminded-$DAY"
    if [ "$CHECK" = 0 ] && [ "${AGE:-0}" -ge 30 ] && [ ! -f "$R" ]; then
      tg "⏳ WhoScored: доставка ${SHA:0:7} ${AGE} ч ждёт приёмки — прогона ежедневника после неё нет" && touch "$R"
    fi
    exit 0
  fi
  RID=${RUN%|*}
  TASKS=$(q "select string_agg(task_id || '=' || coalesce(state,'none'), ' ' order by task_id) from task_instance where dag_id='dag_ingest_whoscored' and run_id='$RID' and task_id in ('discover_catalog','ingest_daily','ingest_matches','ingest_stages','validate_data','validate_bronze_freshness')")
  IE=$(q "select count(*) from import_error")
  HIE=$(q "select count(*) from dag where dag_id in ($DAG_IDS) and has_import_errors")
  log "приёмка ${SHA:0:12} прогоном $RID: $TASKS; import_error=$IE; DAG с ошибкой импорта=$HIE"
  if ! tasks_ok "$TASKS" || [ "$IE" != "0" ] || [ "$HIE" != "0" ]; then
    WHY="прогон $RID: ${TASKS:-задач нет}; import_error=${IE:-?}"
    [ "$CHECK" = 1 ] && { log "заметка: приёмка провалена ($WHY) — cron-тик откатит на ${PREV:0:12}"; exit 0; }
    BUSY=$(busy_reason); [ -z "$BUSY" ] || { log "приёмка провалена, откат ждёт: $BUSY"; exit 0; }
    auto_rollback "$PREV" "$WHY" "$SHA"
  fi
  RUN_WINDOW=$(q "select start_date || '|' || end_date from dag_run where dag_id='dag_ingest_whoscored' and run_id='$RID'")
  [ -n "$RUN_WINDOW" ] && [[ "$RUN_WINDOW" == *"|"* ]] || { log "метабаза не ответила или end_date пуст (окно прогона $RID) — приёмка ${SHA:0:12} повторится следующим тиком"; exit 0; }
  NOW=$(measure "${RUN_WINDOW%|*}" "${RUN_WINDOW#*|}") || { log "Trino не ответил — приёмка ${SHA:0:12} повторится следующим тиком"; exit 0; }
  read -r NM NE NF <<< "$NOW"
  if [ "$NM" -le 0 ] && [ "$NE" -le 0 ]; then
    # Задачи зелёные, а строк нет: источник мог быть пуст — без отката, но и НЕ принято.
    # Доставка остаётся висящей; следующий завершённый прогон разбирается заново.
    [ "$CHECK" = 1 ] && { log "заметка: прогон $RID зелёный, но строк после доставки нет (манифест +$NF) — не принято, без отката"; exit 0; }
    NEXT=$(q "select start_date from dag_run where dag_id='dag_ingest_whoscored' and run_id='$RID'")
    [ -n "$NEXT" ] || { log "метабаза не ответила — повтор следующим тиком"; exit 0; }
    put "$INFLIGHT" "$(grep -v '^after=' "$INFLIGHT")
after=$NEXT" || { touch "$OFF"; tg "🆘 WhoScored: не записан $INFLIGHT — НУЖНЫ РУКИ; автомат выключен"; exit 2; }
    journal "прогон $RID зелёный, строк после доставки 0 (манифест +$NF) — не принято, ждёт следующий прогон"
    tg "⚠️ WhoScored: доставка ${SHA:0:7}: прогон $RID зелёный, но новых строк матчей/событий после доставки нет (манифест +$NF) — НУЖНЫ РУКИ; без отката, не принято, жду следующий прогон"
    exit 0
  fi
  [ "$CHECK" = 1 ] && { log "заметка: приёмка сейчас прошла бы; после доставки матчей +$NM, событий +$NE, манифест +$NF"; exit 0; }
  put "$ACCEPTED_PREV" "$PREV"; put "$ACCEPTED" "$SHA" \
    || { touch "$OFF"; tg "🆘 WhoScored: приёмка ${SHA:0:7} пройдена, но $ACCEPTED не записан — НУЖНЫ РУКИ; автомат выключен"; exit 2; }
  rm -f "$INFLIGHT"
  journal "принято прогоном $RID: матчи +$NM, события +$NE, манифест +$NF"
  tg "✅ WhoScored: доставка ${SHA:0:7} принята прогоном $RID: после доставки матчей +$NM, событий +$NE, манифест +$NF"
  exit 0
fi

# --- доставка: в любой час, когда контур свободен (гриль 29.10); одна попытка на SHA master (защёлка ниже)
BUSY=$(busy_reason)
if [ "$CHECK" = 0 ] && [ "$BUSY" = "контур занят: проход истории" ]; then
  log "жду окно между проходами истории (до 15 минут)"
  for ((i=0; i<30; i++)); do
    sleep 30
    BUSY=$(busy_reason)
    [ "$BUSY" = "контур занят: проход истории" ] || break
  done
fi
if [ -n "$BUSY" ]; then
  [ "$CHECK" = 1 ] && log "заметка: $BUSY" || { log "$BUSY — выход"; exit 0; }
fi

# --- пин = origin/master (в --check без fetch: fetch пишет refs общего .git)
if [ "$CHECK" = 0 ]; then g fetch -q origin || stop "git fetch origin не удался"; fi
SHA=$(g rev-parse origin/master) || stop "нет origin/master"
[ "$CHECK" = 1 ] && log "заметка: --check без fetch — пин по локальному origin/master"
if [ "$SHA" = "$(cat "$REJECTED" 2>/dev/null)" ]; then log "пин ${SHA:0:12} уже откачен — жду нового коммита master"; exit 0; fi
if [ "$SHA" = "$ACC" ] || g diff --quiet "$ACC" "$SHA" -- $WS_PATHS; then
  if [ "$CHECK" = 0 ]; then
    rm -f "$NEEDS_OWNER_FILE"
    [ "$(cat "$APPROVED_TARGET_FILE" 2>/dev/null)" = "$SHA" ] && rm -f "$APPROVED_TARGET_FILE"
  fi
  log "без изменений: пути WhoScored ${ACC:0:12} = ${SHA:0:12}"; exit 0   # каждый час — в журнал не пишем
fi
GUARD_RC=0
run_safe_guard || GUARD_RC=$?
if [ "$GUARD_RC" -eq 10 ]; then
  if [ "$(cat "$APPROVED_TARGET_FILE" 2>/dev/null)" = "$SHA" ]; then
    log "NEEDS_OWNER подтверждён владельцем ($APPROVED_TARGET_FILE) для ${SHA:0:12} — продолжаю проверку CI и доставку"
    [ "$CHECK" = 0 ] && rm -f "$NEEDS_OWNER_FILE"
  else
    log "удержано NEEDS_OWNER (${ACC:0:12} → ${SHA:0:12}): $GUARD_REASONS"
    if [ "$CHECK" = 0 ]; then
      put "$NEEDS_OWNER_FILE" "$GUARD_JSON" || stop "не записан $NEEDS_OWNER_FILE"
      NO_MARK="$STATE/whoscored-needs-owner-notified-${SHA:0:12}"
      if [ ! -f "$NO_MARK" ]; then
        journal "удержано NEEDS_OWNER ${ACC:0:12} → ${SHA:0:12}: $GUARD_REASONS"
        tg "⏸️ WhoScored: доставка ${SHA:0:7} удержана (NEEDS_OWNER): $GUARD_REASONS" && touch "$NO_MARK"
      fi
    fi
    exit 0
  fi
elif [ "$GUARD_RC" -ne 0 ]; then
  stop "ошибка safe_auto_deliver_guard (rc=$GUARD_RC${GUARD_REASONS:+: $GUARD_REASONS})"
fi
[ "$CHECK" = 0 ] && rm -f "$NEEDS_OWNER_FILE"

CI_RC=0
check_github_ci || CI_RC=$?
if [ "$CI_RC" -eq 11 ]; then
  if [ "$CHECK" = 1 ]; then
    stop "GitHub CI для ${SHA:0:12} красный: $CI_REASON"
  fi
  log "GitHub CI для ${SHA:0:12} красный: $CI_REASON"
  CI_MARK="$STATE/whoscored-ci-failed-${SHA:0:12}"
  if [ ! -f "$CI_MARK" ]; then
    journal "отложено CI красный ${SHA:0:12}: $CI_REASON"
    tg "⚠️ WhoScored: доставка ${SHA:0:7} отложена — GitHub CI красный ($CI_REASON)" && touch "$CI_MARK"
  fi
  exit 0
elif [ "$CI_RC" -eq 12 ]; then
  if [ "$CHECK" = 1 ]; then
    log "заметка: GitHub CI для ${SHA:0:12} не готов: $CI_REASON"
  else
    log "GitHub CI для ${SHA:0:12} не готов: $CI_REASON — повтор следующим тиком"
    exit 0
  fi
elif [ "$CI_RC" -ne 0 ]; then
  stop "ошибка проверки GitHub CI (rc=$CI_RC)"
fi

LATCH="$STATE/whoscored-auto-deliver-attempted-${SHA:0:12}"   # одна попытка на SHA, не на сутки
if [ "$CHECK" = 0 ] && [ -f "$LATCH" ]; then log "попытка доставки ${SHA:0:12} уже была — жду нового коммита master"; exit 0; fi
[ "$CHECK" = 0 ] && touch "$LATCH"
[ "$(md5sum < "$SELF" | cut -c1-32)" = "$(g show "$SHA:deploy/whoscored/auto_deliver.sh" 2>/dev/null | md5sum | cut -c1-32)" ] \
  || stop "копия автомата $SELF отстала от master ${SHA:0:7} — переустанови копию (README)"
# Образ по тегу (pull_policy: never): тег мог быть пересобран — тогда compose тихо сменил бы образ.
TAG=$(g show "$SHA:$AF_COMPOSE" | sed -n 's/^ *image: *\(data-platform-airflow[^ ]*\).*/\1/p' | head -1)
[ -n "$TAG" ] && [ "$(docker image inspect -f '{{.Id}}' "$TAG" 2>/dev/null)" = "$(docker inspect -f '{{.Image}}' "$SCHED" 2>/dev/null)" ] \
  || stop "образ '$TAG' из $AF_COMPOSE ≠ образу работающего $SCHED — руками"
for f in $DAG_FILES; do
  g show "$SHA:dags/$f" | python3 -I -S -c 'import sys; compile(sys.stdin.read(), sys.argv[1], "exec")' "$f" \
    || stop "dags/$f из ${SHA:0:7} не компилируется"
done
log "к доставке: ${ACC:0:12} → ${SHA:0:12} ($(g diff --name-only "$ACC" "$SHA" -- $WS_PATHS | wc -l) файлов в путях WhoScored)"
if [ "$CHECK" = 1 ]; then log "проверки пройдены (--check, ничего не записано)"; exit 0; fi

# Проверка выше не блокирует scheduler: стартовавший во время подмены проход истории
# может упасть (принятый владельцем риск #1923). DAG не ставим на паузу;
# приёмка доставки остаётся по ежедневнику, а не по истории.
# --- доставка. Состояние для отката пишется ДО checkout; не записалось — бой не трогаем.
put "$INFLIGHT" "phase=deploying
sha=$SHA
prev=$ACC" || stop "не записан $INFLIGHT — бой не тронут"
if deploy_to "$SHA" "$ACC" 0; then
  put "$INFLIGHT" "phase=delivered
sha=$SHA
prev=$ACC
at=$DELIVERED_AT" || { touch "$OFF"; tg "🆘 WhoScored: ${SHA:0:7} доставлен, но $INFLIGHT не записан — НУЖНЫ РУКИ; автомат выключен"; exit 2; }
  [ "$(cat "$APPROVED_TARGET_FILE" 2>/dev/null)" = "$SHA" ] && rm -f "$APPROVED_TARGET_FILE"
  journal "доставлено ${ACC:0:12} → ${SHA:0:12}, ждёт приёмки прогоном"
  tg "🚚 WhoScored: доставлено ${SHA:0:7} (было ${ACC:0:7}), DAG перечитаны; приёмка — ближайшим прогоном ежедневника"
  exit 0
fi
auto_rollback "$ACC" "доставка: $REASON" "$SHA"
