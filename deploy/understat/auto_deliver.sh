#!/usr/bin/env bash
# Автомат доставки Understat (#1432) в общее боевое дерево планировщика ($TREE).
# С 29.10 (гриль процесса) доставляет в любой час, когда контур свободен; раньше — окно 11:00–08:30 UTC раз в сутки.
# Доставляет из origin/master ТОЛЬКО файлы Understat, перезаписью на месте (`cat >`, инод
# сохраняется, ctime каталогов dags/ и scrapers/ не меняется — сторож WhoScored молчит).
# Режимы: без аргумента — ночной запуск; --check — все проверки без записи;
# --rollback <YYYYMMDD> — возврат .prev-копий той доставки + приёмка. Документ — README.md рядом.
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
set -u -o pipefail

TREE="${TREE:-/root/dpf-whoscored-merge}"
REPO="${REPO:-/root/data-platform-football}"
STATE="${STATE:-/root/watchdog/state}"
OUT="${OUT:-/root/understat-deliveries}"
METADB="${METADB:-postgres}"
TG_ENV="${TG_ENV:-$HOME/.claude/telegram.env}"
MODE="${1:-night}"
SELF="${BASH_SOURCE[0]}"

UNDERSTAT_PATHS="scrapers/understat dags/dag_ingest_understat.py dags/dag_backfill_understat.py dags/utils/understat_tasks.py dags/scripts/run_understat_scraper.py"
# Общие модули, которые импортируют файлы Understat (с транзитивными: default_args → alerts, config → medallion_config).
SHARED_PATHS="scrapers/base scrapers/utils scrapers/__init__.py dags/utils/__init__.py dags/utils/config.py dags/utils/default_args.py dags/utils/alerts.py dags/utils/medallion_config.py"
# Точные совместимые версии общих модулей для Understat.
# alerts/config pins сохраняют ранее проверенное разрешённое отставание.
# medallion/proxy pins ограничены native-путём Understat и regression tests:
# новые зависимости или API требуют пересмотра, произвольные версии запрещены.
# Источник разрешения и доказательства фиксируются в PR/операционном handoff.
ALLOWED_LAG="dags/utils/alerts.py=30c4988a7cf742d67974a9be126e0bfc829b9008 dags/utils/config.py=221a12711ca7651274d22e3539a4b3b20b7284bf dags/utils/medallion_config.py=8b52267bf748ffa3bb0156a89c97774e14c19c91 scrapers/utils/proxy_manager.py=01c904cbbef5f5d694648d97d13baa5431233c5a scrapers/base/trino_manager.py=1e64e7b2148509e88ade408a0f422f434f8ca825"
# Порядок записи файлов вне scrapers/understat/ — импортируемые раньше импортирующих.
DAG_ORDER="dags/utils/understat_tasks.py dags/scripts/run_understat_scraper.py dags/dag_backfill_understat.py dags/dag_ingest_understat.py"
DAGS="dag_ingest_understat dag_backfill_understat"
ACCEPTED_F="$STATE/understat-accepted"
INFLIGHT="$STATE/understat-inflight"
OFF="$STATE/understat-auto-deliver.off"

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
stop() { log "СТОП: $1"; tg "⛔ Understat: $1"; journal "стоп: $1"; exit 1; }
q() {
  if [ "$MODE" = --check ]; then
    timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null
  else
    timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null 9>&-
  fi
}
g() { git -C "$REPO" "$@"; }

# Лишние исходные файлы Understat в бою против коммита $1 (без __pycache__/.pyc).
extra_files() {
  comm -13 <(g ls-tree -r --name-only "$1" | grep -E '^scrapers/understat/|^dags/(.*/)?[^/]*understat[^/]*\.py$' | LC_ALL=C sort -u) \
    <( { (cd "$TREE" && find scrapers/understat -type f ! -path '*/__pycache__/*' ! -name '*.pyc'
         cd "$TREE" && find dags -name '*understat*.py' ! -path '*/__pycache__/*'); } | LC_ALL=C sort -u)
}

# Приёмка: оба DAG перечитаны после CUT без ошибок, своих import_error нет, файлы Understat = BASE.
# CUT берётся ПОСЛЕ всех записей; +60 с — больше таймаута разбора файла (dag_file_processor_timeout
# 50 с по умолчанию): разбор, начатый до окончания записи, приёмку не засчитает.
accept() {
  local cut="$1" base="$2" i d r ok f
  REASON="DAG не перечитаны за 7 мин"
  for i in $(seq 1 21); do
    ok=1
    for d in $DAGS; do
      r=$(q "select has_import_errors, last_parsed_time > timestamptz '$cut' + interval '60 seconds' from dag where dag_id='$d'")
      [ "$r" = "f|t" ] || { ok=0; REASON="$d has_import_errors|перечитан = '${r:-нет ответа}'"; }
    done
    r=$(q "select count(*) from import_error where filename like '%understat%'")
    [ "$r" = "0" ] || { ok=0; REASON="import_error Understat = '${r:-нет ответа}'"; }
    [ "$ok" = 1 ] && break
    sleep 20
  done
  [ "$ok" = 1 ] || return 1
  for f in $(g ls-tree -r --name-only "$base" -- $UNDERSTAT_PATHS); do
    g show "$base:$f" | cmp -s - "$TREE/$f" || { REASON="после записи $f в бою ≠ ${base:0:7}"; return 1; }
  done
  f=$(extra_files "$base"); [ -z "$f" ] || { REASON="лишние файлы Understat в бою: $(echo $f)"; return 1; }
  log "приёмка пройдена (DAG перечитаны после $cut, бой = ${base:0:7})"
}

# Возврат доставки из каталога $1 (файл files: «статус путь» в порядке записи; M попадает туда
# только после проверенной полной .prev-копии, A — до создания файла).
restore() {
  local bk="$1" day="$2" st f rc=0
  while read -r st f; do
    if [ "$st" = A ]; then
      case "$f" in scrapers/understat/*) rm -f "$TREE/$f" || rc=1 ;; *) rc=1 ;; esac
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
  nxt=$(q "select coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) from dag where dag_id in ('dag_ingest_understat','dag_backfill_understat') and not is_paused")
  [ -n "$nxt" ] || { echo "метабаза не ответила (next_dagrun)"; return; }
  [ "$nxt" = 0 ] && return
  left=$(( nxt - $(date -u +%s) ))
  [ "$left" -ge "$NEXT_RUN_MARGIN" ] || echo "до запуска сбора по расписанию $((left/60)) мин (< $((NEXT_RUN_MARGIN/60))) — доставка после прогона"
}
# Причина не трогать бой сейчас (пусто — можно): занятость Understat и запас до запуска DAG по расписанию.
busy_reason() {
  local n
  n=$(q "select count(*) from task_instance where dag_id in ('dag_ingest_understat','dag_backfill_understat') and state in ('running','queued')")
  if [ "$n" != "0" ]; then echo "Understat занят: task_instance running/queued = '${n:-метабаза не ответила}'"
  elif pgrep -f 'run_understat_scrape[r]' >/dev/null; then echo "Understat занят: живой процесс run_understat_scraper"
  else next_run_reason
  fi
}
set_accepted() { echo "$1" > "$ACCEPTED_F.tmp" && mv "$ACCEPTED_F.tmp" "$ACCEPTED_F"; }

if [ "$MODE" != --check ]; then
  exec 9>"$STATE/understat-auto-deliver.lock" || stop "не могу открыть замок"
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
     && accept "$CUT" "$BASE" && { REASON="не записан $ACCEPTED_F"; set_accepted "$BASE"; }; then
    rm -f "$INFLIGHT"
    journal "ручной откат $RB принят"; tg "↩️ Understat: ручной откат доставки $RB принят, бой = ${BASE:0:7}"; exit 0
  fi
  touch "$OFF"; journal "ручной откат $RB НЕ подтверждён ($REASON), выключатель поставлен"
  tg "🆘 Understat: ручной откат $RB НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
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
         && accept "$CUT" "$INF_BASE" && { REASON="не записан $ACCEPTED_F"; set_accepted "$INF_BASE"; }; then
        rm -f "$INFLIGHT"
        journal "прерванная доставка $INF_BK откачена автоматически"
        tg "↩️ Understat: прерванная доставка $INF_BK (${INF_SHA:0:7}) автоматически откачена к ${INF_BASE:0:7}"
        exit 1
      fi
      touch "$OFF"; journal "прерванная доставка $INF_BK: автооткат НЕ подтверждён ($REASON), выключатель поставлен"
      tg "🆘 Understat: прерванная доставка $INF_BK (${INF_SHA:0:7}) — автооткат НЕ подтверждён ($REASON), НУЖНЫ РУКИ; автомат выключен ($OFF)"
      exit 2
    fi
    log "висит $INFLIGHT ($(cat "$INFLIGHT")) — ничего не делаю"
    R="$STATE/understat-inflight-reminded-$DAY"
    [ -f "$R" ] || { tg "🆘 Understat: незавершённая доставка ($(cat "$INFLIGHT")) — НУЖНЫ РУКИ, см. $LOG" && touch "$R"; }
    exit 0
  fi
fi
# --- занятость Understat и запас до прогона; защёлка «одна попытка на SHA» — ниже, после сверки с базой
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
[ "$(md5sum < "$SELF" | cut -c1-32)" = "$(g show "$SHA:deploy/understat/auto_deliver.sh" 2>/dev/null | md5sum | cut -c1-32)" ] \
  || stop "копия автомата отстала от master ${SHA:0:7}, переустанови: cp из master (README)"
LAGGED=""
for f in $(g ls-tree -r --name-only "$SHA" -- $SHARED_PATHS); do
  g show "$SHA:$f" | cmp -s - "$TREE/$f" && continue
  blob=$(g hash-object --no-filters "$TREE/$f" 2>/dev/null)
  if [ -n "$blob" ] && [[ " $ALLOWED_LAG " == *" $f=$blob "* ]]; then LAGGED="$LAGGED $f=${blob:0:8}"; continue; fi
  stop "ОТМЕНА: общий модуль $f в бою ≠ master ${SHA:0:7}"
done
# Состав тоже: удалённый в master или лишний в бою общий модуль (без __pycache__/.pyc) — та же отмена.
EXTRA=$(comm -13 <(g ls-tree -r --name-only "$SHA" -- $SHARED_PATHS | LC_ALL=C sort -u) \
  <(cd "$TREE" && for p in $SHARED_PATHS; do [ -e "$p" ] && find "$p" -type f ! -path '*/__pycache__/*' ! -name '*.pyc'; done | LC_ALL=C sort -u))
[ -z "$EXTRA" ] || stop "ОТМЕНА: общий модуль $(echo $EXTRA) в бою ≠ master ${SHA:0:7} (в master его нет)"
if [ -n "$LAGGED" ]; then
  log "общий модуль отстаёт (разрешено):$LAGGED; master ${SHA:0:7}"
  journal "общий модуль отстаёт (разрешено):$LAGGED"
fi
log "база ${ACC:0:7} → master ${SHA:0:7}; общие модули в бою = master${LAGGED:+ (кроме разрешённого отставания)}"

# --- бой = принятая база по всем файлам Understat (иначе — чужая живая правка)
for f in $(g ls-tree -r --name-only "$ACC" -- $UNDERSTAT_PATHS); do
  g show "$ACC:$f" | cmp -s - "$TREE/$f" || stop "чужая живая правка: $f в бою ≠ принятой базе ${ACC:0:7}"
done
EXTRA=$(extra_files "$ACC"); [ -z "$EXTRA" ] || stop "чужая живая правка: лишние файлы Understat в бою: $(echo $EXTRA)"

# --- список изменений: M — доставить, A в scrapers/understat/ — создать, прочее — руками
# (glob ловит новые *understat*.py в dags/ — их создание тронуло бы сторожевой каталог)
declare -A ST=()
while IFS=$'\t' read -r st p1 p2; do
  [ -n "$st" ] || continue
  case "$st" in
    M) if [[ "$p1" == scrapers/understat/* || " $DAG_ORDER " == *" $p1 "* ]]; then ST[$p1]=M
       else stop "нужны руки: $p1 вне известного порядка записи"; fi ;;
    A) case "$p1" in scrapers/understat/*) ST[$p1]=A ;; *) stop "нужны руки: сторож каталогов — новый файл $p1 вне scrapers/understat/" ;; esac ;;
    *) stop "нужны руки: сторож каталогов — $st $p1 ${p2:-}" ;;
  esac
done < <(g diff --name-status "$ACC" "$SHA" -- $UNDERSTAT_PATHS ':(glob)dags/**/*understat*.py')
if [ "${#ST[@]}" = 0 ]; then
  [ "$ACC" = "$SHA" ] && [ "$MODE" = night ] && exit 0   # тик каждый час: без шума в логе и журнале
  log "нечего доставлять: файлы Understat ${ACC:0:7} = ${SHA:0:7}"
  [ "$MODE" = night ] && { set_accepted "$SHA" || stop "не записан $ACCEPTED_F"; journal "нечего доставлять, база сдвинута"; }
  exit 0
fi
LATCH="$STATE/understat-auto-deliver-attempted-${SHA:0:12}"   # одна попытка на SHA, не на сутки (гриль 29.10)
if [ "$MODE" = night ] && [ -f "$LATCH" ]; then log "попытка доставки ${SHA:0:12} уже была — жду нового коммита master"; exit 0; fi
ORDERED=$(
  printf '%s\n' "${!ST[@]}" | grep '^scrapers/understat/' | grep -v '/__init__\.py$' | LC_ALL=C sort
  printf '%s\n' "${!ST[@]}" | grep '^scrapers/understat/.*__init__\.py$' | LC_ALL=C sort -r
  for f in $DAG_ORDER; do [ -n "${ST[$f]:-}" ] && echo "$f"; done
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
if [ "$MODE" = --check ]; then WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT; fi
for f in $ORDERED; do
  [ "${ST[$f]}" = A ] && [ -e "$TREE/$f" ] && stop "новый файл $f уже есть в бою — чужая правка"
  mkdir -p "$WORK/$(dirname "$f")"
  g show "$SHA:$f" > "$WORK/$f.new" || stop "git show $f"
  case "$f" in *.py)
    python3 -I -S -c 'import sys; compile(open(sys.argv[1], encoding="utf-8").read(), sys.argv[2], "exec")' \
      "$WORK/$f.new" "$f" || stop "$f из ${SHA:0:7} не компилируется" ;;
  esac
done
log "к доставке ($FILES_N): $(for f in $ORDERED; do printf '%s %s; ' "${ST[$f]}" "$f"; done)"
if [ "$MODE" = --check ]; then log "проверки пройдены (--check, ничего не записано)"; exit 0; fi
[ "$MODE" = night ] && touch "$LATCH"

# --- запись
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
    { cp -p "$TREE/$f" "$BK/$f.prev-$BK_ID" && cmp -s "$TREE/$f" "$BK/$f.prev-$BK_ID" && echo "M $f" >> "$BK/files"; } \
      || { WRITE_OK=0; REASON="копия .prev $f"; break; }
  fi
  cat "$BK/$f.new" > "$TREE/$f" && cmp -s "$BK/$f.new" "$TREE/$f" || { WRITE_OK=0; REASON="запись $f"; break; }
  log "  записан ${ST[$f]} $f"
done

if [ "$WRITE_OK" = 1 ]; then CUT=$(q "select now()"); [ -n "$CUT" ] || { WRITE_OK=0; REASON="метабаза не отвечает (now())"; }; fi
if [ "$WRITE_OK" = 1 ] && accept "$CUT" "$SHA"; then
  if ! set_accepted "$SHA"; then
    touch "$OFF"; journal "доставлено, но $ACCEPTED_F не записан"
    tg "🆘 Understat: доставка ${SHA:0:7} принята, но база $ACCEPTED_F не записана — НУЖНЫ РУКИ; автомат выключен"
    exit 2
  fi
  rm -f "$INFLIGHT"
  journal "доставлено: $(echo $ORDERED)"
  tg "✅ Understat: доставлено $FILES_N файлов из ${SHA:0:7}, DAG перечитаны без ошибок"
  exit 0
fi

# --- откат
log "приёмка/запись провалена: $REASON — откат"
WHY="$REASON"
ROK=0
if restore "$BK" "$BK_ID"; then
  CUT=$(q "select now()")
  if [ -z "$CUT" ]; then REASON="метабаза не отвечает"; elif accept "$CUT" "$ACC"; then ROK=1; fi
else REASON="возврат файлов не удался"; fi
if [ "$ROK" = 1 ]; then
  rm -f "$INFLIGHT"; journal "отклонено ($WHY), откачено"
  tg "🔴 Understat: доставка ${SHA:0:7} отклонена ($WHY), откачено, DAG перечитаны"
  exit 1
fi
touch "$OFF"; journal "отклонено ($WHY), откат НЕ подтверждён ($REASON), выключатель поставлен"
tg "🆘 Understat: доставка ${SHA:0:7} отклонена ($WHY), откат НЕ подтверждён ($REASON) — НУЖНЫ РУКИ; автомат выключен ($OFF)"
exit 2
