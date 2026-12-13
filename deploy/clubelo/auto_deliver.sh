#!/usr/bin/env bash
# Автомат доставки ClubElo (#1465) в общее боевое дерево планировщика ($TREE).
# С 29.10 (гриль процесса) доставляет в любой час, когда контур свободен; раньше — окно 01:30–02:25 UTC.
# Копия deploy/understat/auto_deliver.sh: доставляет из origin/master ТОЛЬКО файлы ClubElo
# (включая тесты ClubElo в tests/), перезаписью на месте (`cat >`, инод сохраняется, ctime
# каталогов dags/ и scrapers/ не меняется — сторож WhoScored молчит). Отличие от Understat:
# удаление (D) разрешено внутри scrapers/clubelo/ и тестов ClubElo (так уезжает scraper.py),
# откат возвращает и удалённые файлы; в dags/ и верхнем уровне scrapers/ создание/удаление — руками.
# Режимы: без аргумента — ночной запуск; --check — все проверки без записи;
# --rollback <YYYYMMDD> — возврат .prev-копий той доставки + приёмка. Документ — README.md рядом.
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set -u -o pipefail

TREE="${TREE:-/root/dpf-whoscored-merge}"
REPO="${REPO:-/root/data-platform-football}"
STATE="${STATE:-/root/watchdog/state}"
OUT="${OUT:-/root/clubelo-deliveries}"
METADB="${METADB:-postgres}"
TG_ENV="${TG_ENV:-$HOME/.claude/telegram.env}"
MODE="${1:-night}"
SELF="${BASH_SOURCE[0]}"

# Набор ClubElo (git pathspec). Glob ловит новые *clubelo* в dags/ и верхнем уровне scrapers/
# (их создание/удаление тронуло бы сторожевые каталоги) и тесты ClubElo в tests/.
CLUBELO_PATHS=(scrapers/clubelo dags/dag_ingest_clubelo.py dags/utils/clubelo_tasks.py dags/scripts/run_clubelo_scraper.py
  ':(glob)dags/**/*clubelo*.py' ':(glob)scrapers/*clubelo*' ':(glob)tests/**/*clubelo*' ':(glob)tests/**/*clubelo*/**')
# Общие модули, которые импортируют файлы ClubElo (с транзитивными: default_args → alerts,
# config → medallion_config, scrapers.base.iceberg_writer → scrapers/utils).
SHARED_PATHS="scrapers/base scrapers/utils scrapers/__init__.py dags/utils/__init__.py dags/utils/config.py dags/utils/default_args.py dags/utils/alerts.py dags/utils/medallion_config.py"
# Порядок записи файлов вне scrapers/clubelo/ и tests/ — импортируемые раньше импортирующих.
DAG_ORDER="dags/utils/clubelo_tasks.py dags/scripts/run_clubelo_scraper.py dags/dag_ingest_clubelo.py"
DAGS="dag_ingest_clubelo"
ACCEPTED_F="$STATE/clubelo-accepted"
INFLIGHT="$STATE/clubelo-inflight"
OFF="$STATE/clubelo-auto-deliver.off"

[ "$MODE" = --check ] || mkdir -p "$STATE" "$OUT"
LOG="$OUT/auto_deliver.log"
DAY=$(date -u +%Y%m%d)
SHA="" FILES_N=0

log() { echo "$*"; [ "$MODE" = --check ] || echo "$(date -u +%FT%TZ) [$MODE] $*" >> "$LOG"; }
journal() { [ "$MODE" = --check ] || echo "$(date -u +%FT%TZ) mode=$MODE sha=${SHA:0:12} files=$FILES_N $*" >> "$OUT/journal.log"; }
tg() {
  local text="$1" resp tok_esc
  if [ "$MODE" = "--check" ]; then log "(--check: в Telegram не шлём) $text"; return 0; fi
  if [ ! -f "$TG_ENV" ]; then log "АЛЕРТ НЕ ДОСТАВЛЕН (нет $TG_ENV): $text"; return 1; fi
  # shellcheck disable=SC1090
  . "$TG_ENV"
  tok_esc=${TELEGRAM_BOT_TOKEN:-}
  tok_esc=${tok_esc//\\/\\\\}; tok_esc=${tok_esc//\"/\\\"}; tok_esc=${tok_esc//$'\n'/}
  resp=$(printf 'url = "https://api.telegram.org/bot%s/sendMessage"\n' "$tok_esc" \
    | curl -s --max-time 15 --config - \
      -d chat_id="${TELEGRAM_CHAT_ID:-}" --data-urlencode text="$text" 2>/dev/null)
  case "$resp" in *'"ok":true'*) return 0 ;; esac
  log "АЛЕРТ НЕ ДОСТАВЛЕН (ответ: $(printf '%s' "$resp" | head -c 200)): $text"
  return 1
}
# Стоп с алертом: ничего не записано (или откат уже решён вызывающим).
stop() { log "СТОП: $1"; tg "⛔ ClubElo: $1"; journal "стоп: $1"; exit 1; }
q() {
  if [ "$MODE" = --check ]; then
    timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null
  else
    timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null 9>&-
  fi
}
g() { git -C "$REPO" "$@"; }

# Файл в scrapers/clubelo/ или тест ClubElo в tests/ — там создание и удаление разрешены.
own_dir() { [[ "$1" == scrapers/clubelo/* || ( "$1" == tests/* && "$1" == *clubelo* ) ]]; }

# Файлы ClubElo в коммите $1 — тот же набор, что CLUBELO_PATHS (ls-tree не знает glob-магии).
# Пустой список — ошибка git: без него сверка боя молча пропускалась бы.
own_files() {
  local list
  list=$(g ls-tree -r --name-only "$1" \
    | grep -E '^scrapers/clubelo/|^scrapers/[^/]*clubelo[^/]*$|^dags/(.*/)?[^/]*clubelo[^/]*\.py$|^tests/(.*/)?[^/]*clubelo' \
    | LC_ALL=C sort -u)
  [ -n "$list" ] || return 1
  echo "$list"
}

# Лишние исходные файлы ClubElo в бою против коммита $1 (без __pycache__/.pyc).
extra_files() {
  comm -13 <(own_files "$1") \
    <( { cd "$TREE" && find scrapers/clubelo tests -type f -path '*clubelo*' ! -path '*/__pycache__/*' ! -name '*.pyc' 2>/dev/null
         find scrapers -maxdepth 1 -type f -name '*clubelo*' ! -name '*.pyc'
         find dags -name '*clubelo*.py' ! -path '*/__pycache__/*'; } | LC_ALL=C sort -u)
}

# Приёмка: DAG перечитан после CUT без ошибок, своих import_error нет, файлы ClubElo = BASE.
# CUT берётся ПОСЛЕ всех записей; +60 с — больше таймаута разбора файла (dag_file_processor_timeout
# 50 с по умолчанию): разбор, начатый до окончания записи, приёмку не засчитает.
accept() {
  local cut="$1" base="$2" snapshot="${3:-}" i d r ok f
  REASON="DAG не перечитаны за 7 мин"
  for i in $(seq 1 21); do
    ok=1
    for d in $DAGS; do
      r=$(q "select has_import_errors, last_parsed_time > timestamptz '$cut' + interval '60 seconds' from dag where dag_id='$d'")
      [ "$r" = "f|t" ] || { ok=0; REASON="$d has_import_errors|перечитан = '${r:-нет ответа}'"; }
    done
    r=$(q "select count(*) from import_error where filename like '%clubelo%'")
    [ "$r" = "0" ] || { ok=0; REASON="import_error ClubElo = '${r:-нет ответа}'"; }
    [ "$ok" = 1 ] && break
    sleep 20
  done
  [ "$ok" = 1 ] || return 1
  if [ -n "$snapshot" ] && [ -f "$snapshot/own-before.sha256" ]; then
    (cd "$TREE" && sha256sum -c "$snapshot/own-before.sha256" >/dev/null) \
      || { REASON="откат не равен исходному снимку"; return 1; }
    cmp -s "$snapshot/own-before" <({ own_files "$base"; extra_files "$base"; } | sed '/^$/d' | LC_ALL=C sort -u) \
      || { REASON="состав ClubElo после отката изменился"; return 1; }
    log "приёмка отката пройдена (исходный снимок ClubElo)"
    return 0
  fi
  OWN=$(own_files "$base") || { REASON="нет списка файлов ClubElo в ${base:0:7}"; return 1; }
  for f in $OWN; do
    g show "$base:$f" | cmp -s - "$TREE/$f" || { REASON="после записи $f в бою ≠ ${base:0:7}"; return 1; }
  done
  f=$(extra_files "$base"); [ -z "$f" ] || { REASON="лишние файлы ClubElo в бою: $(echo $f)"; return 1; }
  log "приёмка пройдена (DAG перечитаны после $cut, бой = ${base:0:7})"
}

# Возврат доставки из каталога $1 (файл files: «статус путь» в порядке записи; M и D попадают
# туда только после проверенной полной .prev-копии, A — до создания файла).
restore() {
  local bk="$1" day="$2" st f rc=0
  while read -r st f; do
    if [ "$st" = A ]; then
      if own_dir "$f"; then rm -f "${TREE:?}/${f:?}" || rc=1; else rc=1; fi
    elif [ -f "$bk/$f.prev-$day" ]; then
      cat "$bk/$f.prev-$day" > "$TREE/$f" && cmp -s "$bk/$f.prev-$day" "$TREE/$f" || rc=1
    fi
    log "  возвращён $st $f"
  done < "$bk/files"
  return $rc
}

# Гриль 29.10: доставка в любой час, когда контур свободен. Вместо окна по часам — запас до ближайшего
# запуска сбора по расписанию Airflow (dag.next_dagrun_create_after; DAG без расписания и на паузе не считаются).
NEXT_RUN_MARGIN=${NEXT_RUN_MARGIN:-1800}   # секунд; хватает на доставку, перечитывание DAG и откат
next_run_reason() {
  local nxt left
  nxt=$(q "select coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) from dag where dag_id in ('dag_ingest_clubelo') and not is_paused")
  [ -n "$nxt" ] || { echo "метабаза не ответила (next_dagrun)"; return; }
  [ "$nxt" = 0 ] && return
  left=$(( nxt - $(date -u +%s) ))
  [ "$left" -ge "$NEXT_RUN_MARGIN" ] || echo "до запуска сбора по расписанию $((left/60)) мин (< $((NEXT_RUN_MARGIN/60))) — доставка после прогона"
}
# Причина не трогать бой сейчас (пусто — можно): занятость ClubElo и запас до запуска DAG по расписанию.
busy_reason() {
  local n
  n=$(q "select count(*) from task_instance where dag_id='dag_ingest_clubelo' and state in ('running','queued')")
  if [ "$n" != "0" ]; then echo "ClubElo занят: task_instance running/queued = '${n:-метабаза не ответила}'"
  elif pgrep -f 'run_clubelo_scrape[r]' >/dev/null; then echo "ClubElo занят: живой процесс run_clubelo_scraper"
  else next_run_reason
  fi
}
set_accepted() { echo "$1" > "$ACCEPTED_F.tmp" && mv "$ACCEPTED_F.tmp" "$ACCEPTED_F"; }
# Отпечаток общих модулей в бою: пока ни master ($SHA), ни $SHARED_PATHS в $TREE не менялись,
# повторный ночной тик не гоняет pytest и не шлёт дублирующий Telegram-спам каждый час,
# но автоматически разблокируется сразу после ручной доставки недостающего общего модуля в $TREE.
shared_sig() {
  (
    cd "$TREE" 2>/dev/null || { printf 'NO_TREE\n'; exit 0; }
    for p in $SHARED_PATHS; do
      if [ ! -e "$p" ] && [ ! -L "$p" ]; then printf 'M %s\n' "$p"; fi
    done
    LC_ALL=C find $SHARED_PATHS \( -path '*/__pycache__' -o -name '*.pyc' \) -prune \
      -o -type l -print -o -type f -print 2>/dev/null | LC_ALL=C sort | while IFS= read -r f; do
      if [ -L "$f" ]; then printf 'L %s %s\n' "$f" "$(readlink "$f")"
      else sha256sum "$f" 2>/dev/null || printf 'E %s\n' "$f"
      fi
    done
  ) | sha256sum | cut -c1-12
}

if [ "$MODE" != --check ]; then
  exec 9>"$STATE/clubelo-auto-deliver.lock" || stop "не могу открыть замок"
  flock -n 9; frc=$?
  if [ "$frc" != 0 ]; then
    [ "$frc" = 1 ] && { log "другой запуск держит замок — выход"; exit 0; }
    stop "flock отказал кодом $frc (не конкуренция)"
  fi
fi

if [ "$MODE" = "--rollback" ]; then
  RB="${2:-}"; BK="$OUT/$RB"
  [ -n "$RB" ] && [ -f "$BK/files" ] && [ -f "$BK/accepted-before" ] || stop "--rollback: нет $BK/files или accepted-before"
  BASE=$(cat "$BK/accepted-before"); SHA=$BASE; FILES_N=$(wc -l < "$BK/files")
  BUSY=$(busy_reason); [ -z "$BUSY" ] || stop "--rollback $RB не выполнен: $BUSY"
  echo "rollback $RB" > "$INFLIGHT" || stop "--rollback $RB: не записан $INFLIGHT — бой не тронут"
  REASON="возврат файлов не удался"
  if restore "$BK" "$RB" && { REASON="метабаза не отвечает"; CUT=$(q "select now()"); [ -n "$CUT" ]; } \
     && accept "$CUT" "$BASE" "$BK" && { REASON="не записан $ACCEPTED_F"; set_accepted "$BASE"; }; then
    rm -f "$INFLIGHT"
    journal "ручной откат $RB принят"; tg "↩️ ClubElo: ручной откат доставки $RB принят, база ${BASE:0:7}, исходные файлы восстановлены"; exit 0
  fi
  touch "$OFF"; journal "ручной откат $RB НЕ подтверждён ($REASON), выключатель поставлен"
  tg "🆘 ClubElo: ручной откат $RB НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
  exit 2
fi
[ "$MODE" = night ] || [ "$MODE" = --check ] || { echo "режимы: (без аргумента) | --check | --rollback <YYYYMMDD[-N]>"; exit 2; }

# --- защёлки ночного режима (в --check только отмечаются)
if [ -f "$OFF" ]; then
  [ "$MODE" = --check ] && log "заметка: стоит выключатель $OFF" || { log "выключатель $OFF — выход"; exit 0; }
fi
if [ -f "$INFLIGHT" ]; then
  if [ "$MODE" = --check ]; then log "заметка: висит $INFLIGHT"
  else
    read -r INF_SHA INF_BK < "$INFLIGHT" || true
    if [ "${INF_SHA:-}" != "rollback" ] && [ -n "${INF_BK:-}" ] \
       && [ -f "$OUT/$INF_BK/files" ] && [ -f "$OUT/$INF_BK/accepted-before" ]; then
      BUSY=$(busy_reason)
      [ -z "$BUSY" ] || { log "прерванная доставка $INF_BK, автооткат ждёт: $BUSY"; exit 0; }
      INF_BASE=$(cat "$OUT/$INF_BK/accepted-before"); SHA=$INF_SHA
      REASON="возврат файлов не удался"
      if restore "$OUT/$INF_BK" "$INF_BK" && { REASON="метабаза не отвечает"; CUT=$(q "select now()"); [ -n "$CUT" ]; } \
         && accept "$CUT" "$INF_BASE" "$OUT/$INF_BK" && { REASON="не записан $ACCEPTED_F"; set_accepted "$INF_BASE"; }; then
        rm -f "$INFLIGHT"
        journal "прерванная доставка $INF_BK откачена автоматически"
        tg "↩️ ClubElo: прерванная доставка $INF_BK (${INF_SHA:0:7}) автоматически откачена к ${INF_BASE:0:7}"
        exit 1
      fi
      touch "$OFF"; journal "прерванная доставка $INF_BK: автооткат НЕ подтверждён ($REASON), выключатель поставлен"
      tg "🆘 ClubElo: прерванная доставка $INF_BK (${INF_SHA:0:7}) — автооткат НЕ подтверждён ($REASON), НУЖНЫ РУКИ; автомат выключен ($OFF)"
      exit 2
    fi
    log "висит $INFLIGHT ($(cat "$INFLIGHT")) — ничего не делаю"
    R="$STATE/clubelo-inflight-reminded-$DAY"
    [ -f "$R" ] || { tg "🆘 ClubElo: незавершённая доставка ($(cat "$INFLIGHT")) — НУЖНЫ РУКИ, см. $LOG" && touch "$R"; }
    exit 0
  fi
fi
# --- занятость ClubElo и запас до прогона; защёлка «одна попытка на SHA» — ниже, после сверки с базой
BUSY=$(busy_reason)
if [ -n "$BUSY" ]; then
  [ "$MODE" = --check ] && log "заметка: $BUSY" || { log "$BUSY — выход"; exit 0; }
fi

# --- база, самопроверка, общие модули
g fetch -q origin || stop "git fetch origin не удался"
SHA=$(g rev-parse origin/master) || stop "нет origin/master"
ACC=$(cat "$ACCEPTED_F" 2>/dev/null)
[[ "$ACC" =~ ^[0-9a-f]{40}$ ]] && g cat-file -e "$ACC^{commit}" 2>/dev/null \
  || stop "автомат не знает базы: $ACCEPTED_F пуст/не SHA/нет такого коммита — посей руками (README)"
[ "$(md5sum < "$SELF" | cut -c1-32)" = "$(g show "$SHA:deploy/clubelo/auto_deliver.sh" 2>/dev/null | md5sum | cut -c1-32)" ] \
  || stop "копия автомата отстала от master ${SHA:0:7}, переустанови: cp из master (README)"
# Кандидат фиксирован SHA; shared целиком заменяются снимком боя, включая удаления.
COMPAT_BLOCKED="$STATE/clubelo-compat-blocked-${SHA:0:12}-$(shared_sig)"
if [ "$MODE" = night ] && [ -f "$COMPAT_BLOCKED" ]; then
  log "СТОП: ОТМЕНА: совместимость ClubElo с общими модулями не подтверждена (повтор ${SHA:0:12}, алерт уже отправлен)"
  exit 1
fi
COMPAT=$(mktemp -d) || stop "ОТМЕНА: временная копия"
trap 'rm -rf "${COMPAT:?}"; [ -z "${CHECK_WORK:-}" ] || rm -rf "${CHECK_WORK:?}"' EXIT
g archive "$SHA" | tar -x -C "$COMPAT" || stop "ОТМЕНА: git archive кандидата"
CHECKER="$COMPAT/deploy/clubelo/check_compatibility.py"
CHECK_PY="${CHECK_PY:-/root/.venvs/dpf-test/bin/python}"
# Внешний timeout покрывает также чтение/копирование и ошибки тестового окружения.
# 990 с: внутренний бюджет чекера поднят до 900 с — набор ClubElo вырос до ~442 с (21.11).
if ! timeout 990 "$CHECK_PY" -I "$CHECKER" prepare "$COMPAT" "$TREE" $SHARED_PATHS; then
  [ "$MODE" = night ] && touch "$COMPAT_BLOCKED"
  stop "ОТМЕНА: совместимость ClubElo с общими модулями не подтверждена"
fi
[ "$MODE" = night ] && rm -f "$STATE"/clubelo-compat-blocked-*
log "база ${ACC:0:7} → master ${SHA:0:7}; совместимость общих модулей проверена"

# --- бой = база ИЛИ target: ранее вручную доставленные файлы допустимы.
OWN=$(own_files "$ACC") || stop "нет списка файлов ClubElo в базе ${ACC:0:7}"
for f in $OWN; do
  g show "$ACC:$f" | cmp -s - "$TREE/$f" && continue
  g show "$SHA:$f" 2>/dev/null | cmp -s - "$TREE/$f" \
    || stop "чужая живая правка: $f в бою ≠ базе и target"
done
EXTRA=$(extra_files "$ACC")
for f in $EXTRA; do
  g show "$SHA:$f" 2>/dev/null | cmp -s - "$TREE/$f" \
    || stop "чужая живая правка: лишние файлы ClubElo в бою: $f"
done

# --- список изменений: M — доставить; A/D в scrapers/clubelo/ и тестах ClubElo — создать/удалить;
# прочее — руками. --no-renames: переименование = D + A и проходит те же правила.
declare -A ST=()
while IFS=$'\t' read -r st p1 p2; do
  [ -n "$st" ] || continue
  case "$st" in
    M) if own_dir "$p1" || [[ " $DAG_ORDER " == *" $p1 "* ]]; then ST[$p1]=M
       else stop "нужны руки: $p1 вне известного порядка записи"; fi ;;
    A|D) if own_dir "$p1"; then ST[$p1]=$st
         else stop "нужны руки: сторож каталогов — $st $p1 вне scrapers/clubelo/ и тестов ClubElo"; fi ;;
    *) stop "нужны руки: сторож каталогов — $st $p1 ${p2:-}" ;;
  esac
done < <(g diff --no-renames --name-status "$ACC" "$SHA" -- "${CLUBELO_PATHS[@]}")
if [ "${#ST[@]}" = 0 ]; then
  [ "$ACC" = "$SHA" ] && [ "$MODE" = night ] && exit 0   # тик каждый час: без шума в логе и журнале
  log "нечего доставлять: файлы ClubElo ${ACC:0:7} = ${SHA:0:7}"
  [ "$MODE" = night ] && { set_accepted "$SHA" || stop "не записан $ACCEPTED_F"; journal "нечего доставлять, база сдвинута"; }
  exit 0
fi
LATCH="$STATE/clubelo-auto-deliver-attempted-${SHA:0:12}"   # одна попытка на SHA, не на сутки (гриль 29.10)
if [ "$MODE" = night ] && [ -f "$LATCH" ]; then log "попытка доставки ${SHA:0:12} уже была — жду нового коммита master"; exit 0; fi
# Порядок: модули ClubElo (__init__ последним), DAG-файлы, тесты, удаления — в самом конце.
live() { for f in "${!ST[@]}"; do [ "${ST[$f]}" != D ] && echo "$f"; done; }
ORDERED=$(
  live | grep '^scrapers/clubelo/' | grep -v '/__init__\.py$' | LC_ALL=C sort
  live | grep '^scrapers/clubelo/.*__init__\.py$' | LC_ALL=C sort -r
  for f in $DAG_ORDER; do [ -n "${ST[$f]:-}" ] && echo "$f"; done
  live | grep '^tests/' | LC_ALL=C sort
  for f in "${!ST[@]}"; do [ "${ST[$f]}" = D ] && echo "$f"; done | LC_ALL=C sort
)
FILES_N=$(echo "$ORDERED" | wc -l)

# --- предзапись: новые байты во временную папку, *.py компилируются (строкой, без .pyc)
# Вторая доставка за те же UTC-сутки не затирает $OUT/$DAY (ADL-P0-03): получает $OUT/$DAY-2, -3...
BK_ID="$DAY"
if [ "$MODE" != --check ] && [ -e "$OUT/$BK_ID/accepted-before" ]; then
  bk_n=2
  while [ -e "$OUT/${DAY}-${bk_n}/accepted-before" ]; do bk_n=$((bk_n + 1)); done
  BK_ID="${DAY}-${bk_n}"
fi
BK="$OUT/$BK_ID"; WORK="$BK"
if [ "$MODE" = --check ]; then WORK=$(mktemp -d); CHECK_WORK=$WORK; fi
for f in $ORDERED; do
  # Новый относительно базы файл уже мог быть доставлен вручную. Сохранить .prev.
  if [ "${ST[$f]}" = A ] && [ -e "$TREE/$f" ]; then ST[$f]=M; fi
  [ "${ST[$f]}" = D ] && continue
  mkdir -p "$WORK/$(dirname "$f")"
  g show "$SHA:$f" > "$WORK/$f.new" || stop "git show $f"
  case "$f" in *.py)
    python3 -I -S -c 'import sys; compile(open(sys.argv[1], encoding="utf-8").read(), sys.argv[2], "exec")' \
      "$WORK/$f.new" "$f" || stop "$f из ${SHA:0:7} не компилируется" ;;
  esac
done
log "к доставке ($FILES_N): $(for f in $ORDERED; do printf '%s %s; ' "${ST[$f]}" "$f"; done)"
"$CHECK_PY" -I "$CHECKER" verify "$COMPAT" "$TREE" $SHARED_PATHS \
  || stop "ОТМЕНА: общие модули изменились после проверки"
BUSY=$(busy_reason)
[ -z "$BUSY" ] || stop "ОТМЕНА: перед записью $BUSY"
if [ "$MODE" = --check ]; then log "проверки пройдены (--check, ничего не записано)"; exit 0; fi
[ "$MODE" = night ] && touch "$LATCH"

# --- запись
# Снимок полного смешанного набора для проверки отката, база остаётся прежней.
{ printf '%s\n' "$OWN"; [ -z "$EXTRA" ] || printf '%s\n' "$EXTRA"; } | LC_ALL=C sort -u > "$BK/own-before" \
  || stop "не записан состав ClubElo до доставки"
(cd "$TREE" && while read -r f; do sha256sum "$f" || exit 1; done < "$BK/own-before") > "$BK/own-before.sha256" \
  || stop "не записан снимок ClubElo до доставки"
# Состояние для отката пишется ДО первой записи в бой; не записалось — в бой не идём.
{ echo "$SHA $BK_ID" > "$INFLIGHT" && echo "$ACC" > "$BK/accepted-before" && : > "$BK/files"; } \
  || { rm -f "$INFLIGHT"; stop "не записано состояние доставки (inflight/accepted-before/files) — бой не тронут"; }
WRITE_OK=1
for f in $ORDERED; do
  mkdir -p "$BK/$(dirname "$f")" || { WRITE_OK=0; REASON="каталог копии $f"; break; }
  if [ "${ST[$f]}" = A ]; then
    { : > "$BK/$f.absent-$BK_ID" && echo "A $f" >> "$BK/files" && mkdir -p "$TREE/$(dirname "$f")"; } \
      || { WRITE_OK=0; REASON="подготовка нового $f"; break; }
  else
    { cp -p "$TREE/$f" "$BK/$f.prev-$BK_ID" && cmp -s "$TREE/$f" "$BK/$f.prev-$BK_ID" && echo "${ST[$f]} $f" >> "$BK/files"; } \
      || { WRITE_OK=0; REASON="копия .prev $f"; break; }
  fi
  if [ "${ST[$f]}" = D ]; then
    rm -f "${TREE:?}/${f:?}" && [ ! -e "$TREE/$f" ] || { WRITE_OK=0; REASON="удаление $f"; break; }
    log "  удалён D $f"
  else
    cat "$BK/$f.new" > "$TREE/$f" && cmp -s "$BK/$f.new" "$TREE/$f" || { WRITE_OK=0; REASON="запись $f"; break; }
    log "  записан ${ST[$f]} $f"
  fi
done

if [ "$WRITE_OK" = 1 ]; then CUT=$(q "select now()"); [ -n "$CUT" ] || { WRITE_OK=0; REASON="метабаза не отвечает (now())"; }; fi
if [ "$WRITE_OK" = 1 ] && accept "$CUT" "$SHA"; then
  if ! set_accepted "$SHA"; then
    touch "$OFF"; journal "доставлено, но $ACCEPTED_F не записан"
    tg "🆘 ClubElo: доставка ${SHA:0:7} принята, но база $ACCEPTED_F не записана — НУЖНЫ РУКИ; автомат выключен"
    exit 2
  fi
  rm -f "$INFLIGHT"
  journal "доставлено: $(echo $ORDERED)"
  tg "✅ ClubElo: доставлено $FILES_N файлов из ${SHA:0:7}, DAG перечитаны без ошибок"
  exit 0
fi

# --- откат
log "приёмка/запись провалена: $REASON — откат"
WHY="$REASON"
ROK=0
if restore "$BK" "$BK_ID"; then
  CUT=$(q "select now()")
  if [ -z "$CUT" ]; then REASON="метабаза не отвечает"; elif accept "$CUT" "$ACC" "$BK"; then ROK=1; fi
else REASON="возврат файлов не удался"; fi
if [ "$ROK" = 1 ]; then
  rm -f "$INFLIGHT"; journal "отклонено ($WHY), откачено"
  tg "🔴 ClubElo: доставка ${SHA:0:7} отклонена ($WHY), откачено, DAG перечитаны"
  exit 1
fi
touch "$OFF"; journal "отклонено ($WHY), откат НЕ подтверждён ($REASON), выключатель поставлен"
tg "🆘 ClubElo: доставка ${SHA:0:7} отклонена ($WHY), откат НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
exit 2
