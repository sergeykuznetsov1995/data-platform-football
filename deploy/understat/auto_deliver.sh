#!/usr/bin/env bash
# Автомат доставки Understat (#1432) в общее боевое дерево планировщика ($TREE).
# Канонический путь на хосте: /usr/local/libexec/understat/auto_deliver.sh; логи и копии:
# /var/lib/dpf/understat/deliveries.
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
OUT="${OUT:-/var/lib/dpf/understat/deliveries}"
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

mkdir -p "$STATE" "$OUT"
LOG="$OUT/auto_deliver.log"
DAY=$(date -u +%Y%m%d)
SHA="" FILES_N=0

log() { echo "$(date -u +%FT%TZ) [$MODE] $*" >> "$LOG"; echo "$*"; }
journal() { echo "$(date -u +%FT%TZ) mode=$MODE sha=${SHA:0:12} files=$FILES_N $*" >> "$OUT/journal.log"; }
tg() {
  local text="$1" resp
  if [ "$MODE" = "--check" ]; then log "(--check: в Telegram не шлём) $text"; return 0; fi
  if [ ! -f "$TG_ENV" ]; then log "АЛЕРТ НЕ ДОСТАВЛЕН (нет $TG_ENV): $text"; return 1; fi
  # shellcheck disable=SC1090
  . "$TG_ENV"
  resp=$(curl -s --max-time 15 "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN:-}/sendMessage" \
    -d chat_id="${TELEGRAM_CHAT_ID:-}" --data-urlencode text="$text" 2>/dev/null)
  case "$resp" in *'"ok":true'*) return 0 ;; esac
  log "АЛЕРТ НЕ ДОСТАВЛЕН (ответ: $(printf '%s' "$resp" | head -c 200)): $text"
  return 1
}
# Стоп с алертом: ничего не записано (или откат уже решён вызывающим).
stop() { log "СТОП: $1"; tg "⛔ Understat: $1"; journal "стоп: $1"; exit 1; }
q() { docker exec "$METADB" psql -U airflow -d airflow -At -c "$1" 2>/dev/null; }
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

exec 9>"$STATE/understat-auto-deliver.lock"
flock -n 9 || { log "другой запуск держит замок — выход"; exit 0; }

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
[ "$MODE" = night ] || [ "$MODE" = --check ] || { echo "режимы: (без аргумента) | --check | --rollback <YYYYMMDD>"; exit 2; }

# --- защёлки ночного режима (в --check только отмечаются)
if [ -f "$OFF" ]; then
  [ "$MODE" = --check ] && log "заметка: стоит выключатель $OFF" || { log "выключатель $OFF — выход"; exit 0; }
fi
if [ -f "$INFLIGHT" ]; then
  if [ "$MODE" = --check ]; then log "заметка: висит $INFLIGHT"
  else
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
  if [ "$MODE" = night ]; then
    rm -f "$STATE/understat-needs-owner.json"
    [ "$(cat "$STATE/understat-approved-target" 2>/dev/null)" = "$SHA" ] && rm -f "$STATE/understat-approved-target"
  fi
  [ "$ACC" = "$SHA" ] && [ "$MODE" = night ] && exit 0   # тик каждый час: без шума в логе и журнале
  log "нечего доставлять: файлы Understat ${ACC:0:7} = ${SHA:0:7}"
  [ "$MODE" = night ] && { set_accepted "$SHA" || stop "не записан $ACCEPTED_F"; journal "нечего доставлять, база сдвинута"; }
  exit 0
fi
WORK_TMP=""
GUARD_TMP=$(mktemp -d) || stop "ОТМЕНА: временный каталог классификатора"
trap '[ -z "${WORK_TMP:-}" ] || rm -rf "${WORK_TMP:?}"; [ -z "${GUARD_TMP:-}" ] || rm -rf "${GUARD_TMP:?}"' EXIT
GUARD_SCRIPT="$GUARD_TMP/deploy/understat/safe_auto_deliver_guard.py"
GUARD_JSON="$GUARD_TMP/guard.json"
APPROVED_F="$STATE/understat-approved-target"
NEEDS_OWNER_F="$STATE/understat-needs-owner.json"
if g cat-file -e "$SHA:deploy/understat/safe_auto_deliver_guard.py" 2>/dev/null; then
  g archive "$SHA" -- deploy/shared/safe_auto_deliver_guard.py deploy/understat/safe_auto_deliver_guard.py \
    | tar -x -C "$GUARD_TMP" || stop "ОТМЕНА: извлечение safe_auto_deliver_guard"
fi
if [ -f "$GUARD_SCRIPT" ]; then
  python3 "$GUARD_SCRIPT" --source-only --repo "$REPO" --prod-sha "$ACC" --target-sha "$SHA" --json > "$GUARD_JSON"
  GUARD_RC=$?
  if [ "$GUARD_RC" -eq 10 ]; then
    if [ "$(cat "$APPROVED_F" 2>/dev/null)" = "$SHA" ]; then
      log "NEEDS_OWNER подтверждён владельцем (${SHA:0:12}) — продолжаю доставку"
    elif [ "$MODE" = --check ]; then
      log "пауза NEEDS_OWNER (--check) для ${SHA:0:12}: $(tr '\n' ' ' < "$GUARD_JSON" | head -c 300)"
      exit 0
    else
      cp "$GUARD_JSON" "$NEEDS_OWNER_F.tmp" && mv "$NEEDS_OWNER_F.tmp" "$NEEDS_OWNER_F"
      log "пауза NEEDS_OWNER для ${SHA:0:12} — ждём подтверждения владельца (выключатель НЕ ставится)"
      R="$STATE/understat-needs-owner-reminded-${SHA:0:12}-$DAY"
      [ -f "$R" ] || { tg "⏸️ Understat: автодоставка ${SHA:0:7} ждёт владельца (NEEDS_OWNER), см. $NEEDS_OWNER_F" && touch "$R"; }
      exit 0
    fi
  elif [ "$GUARD_RC" -ne 0 ]; then
    stop "ошибка safe_auto_deliver_guard (rc=$GUARD_RC)"
  elif [ "$MODE" = night ]; then
    rm -f "$NEEDS_OWNER_F"
  fi
fi
LATCH="$STATE/understat-auto-deliver-attempted-${SHA:0:12}"   # одна попытка на SHA, не на сутки (гриль 29.10)
if [ "$MODE" = night ] && [ -f "$LATCH" ]; then log "попытка доставки ${SHA:0:12} уже была — жду нового коммита master"; exit 0; fi
[ "$MODE" = night ] && touch "$LATCH"
ORDERED=$(
  printf '%s\n' "${!ST[@]}" | grep '^scrapers/understat/' | grep -v '/__init__\.py$' | LC_ALL=C sort
  printf '%s\n' "${!ST[@]}" | grep '^scrapers/understat/.*__init__\.py$' | LC_ALL=C sort -r
  for f in $DAG_ORDER; do [ -n "${ST[$f]:-}" ] && echo "$f"; done
)
FILES_N=$(echo "$ORDERED" | wc -l)

# --- предзапись: новые байты во временную папку, *.py компилируются (строкой, без .pyc)
BK="$OUT/$DAY"; WORK="$BK"
if [ "$MODE" = --check ]; then WORK=$(mktemp -d); WORK_TMP="$WORK"; fi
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
if [ "$MODE" = --check ]; then log "проверки пройдены (--check, ничего не записано)"; journal "check: проверки пройдены"; exit 0; fi

# --- запись
# Состояние для отката пишется ДО первой записи в бой; не записалось — в бой не идём.
{ echo "$SHA $DAY" > "$INFLIGHT" && echo "$ACC" > "$BK/accepted-before" && : > "$BK/files"; } \
  || { rm -f "$INFLIGHT"; stop "не записано состояние доставки (inflight/accepted-before/files) — бой не тронут"; }
WRITE_OK=1
for f in $ORDERED; do
  if [ "${ST[$f]}" = A ]; then
    { : > "$BK/$f.absent-$DAY" && echo "A $f" >> "$BK/files" && mkdir -p "$TREE/$(dirname "$f")"; } \
      || { WRITE_OK=0; REASON="подготовка нового $f"; break; }
  else
    { cp -p "$TREE/$f" "$BK/$f.prev-$DAY" && cmp -s "$TREE/$f" "$BK/$f.prev-$DAY" && echo "M $f" >> "$BK/files"; } \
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
  rm -f "$INFLIGHT" "$NEEDS_OWNER_F"
  [ "$(cat "$APPROVED_F" 2>/dev/null)" = "$SHA" ] && rm -f "$APPROVED_F"
  journal "доставлено: $(echo $ORDERED)"
  tg "✅ Understat: доставлено $FILES_N файлов из ${SHA:0:7}, DAG перечитаны без ошибок"
  exit 0
fi

# --- откат
log "приёмка/запись провалена: $REASON — откат"
WHY="$REASON"
ROK=0
if restore "$BK" "$DAY"; then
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
