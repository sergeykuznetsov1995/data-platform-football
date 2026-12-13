#!/bin/bash
# Автомат доставки SofaScore: когда контур свободен и до ближайшего прогона по расписанию
# хватает запаса, сам ставит master в бой, принимает результат, при любой поломке ОТКАТЫВАЕТ
# и докладывает в Telegram. Часового окна нет (#1980, гриль 30.10: «доставка в любой час,
# когда сбор не идёт»); ночное окно 03:30–06:00 UTC — лишь частный случай свободного контура.
#
# Заведён решением владельца 03.09 (гриль, решение №4: канарейку убрать, «любая правка
# едет автоматом ночью»). До него доставка была привязана к живой сессии: код лежал в
# master, а в бою стоял старый — иногда сутками.
#
# Cron: */5 * * * * <каталог установки>/auto_deliver.sh   (запас и одноразовость — внутри)
# Все пути машины — из env-файла контура (deploy/sofascore/sofascore.env.example);
# скрипт не правится ни под машину, ни под релиз.
#
# Чем это НЕ похоже на автомат FotMob, с которого скопирована машинерия (замок, очередь
# алертов, защёлка, выключатель, маркеры INFLIGHT/ACCEPTED):
#   * у FotMob одно неподвижное дерево, доставка = `git checkout -f` внутри него, цель и
#     откат — короткие SHA в env-файле. У SofaScore — РОТАЦИЯ КАТАЛОГОВ: freeze_release.sh
#     клонирует репозиторий в release-<gitsha8>, deploy.sh перепинивает три строки
#     env-файла и ПЕРЕСОЗДАЁТ scheduler и три шлюза. Поэтому цель — origin/master (пин не
#     нужен), откат — ПУТЬ к прежнему дереву (снимок, снимаемый перед доставкой), а
#     доказательство доставки — монты живых контейнеров, а не HEAD дерева.
#   * откат повторным вызовом deploy.sh невозможен: он требует
#     configs/sofascore/workload_policy.json, которого в старых деревьях нет (exit 2).
#     Откат — своя процедура, комплектом и best-effort (см. «Провал» ниже).
#   * postdeploy_checks.sh машинной приёмкой служить не может: раздел 6 даёт шесть ложных
#     ✗ на нераскрытых ${VAR} из `systemctl show -p ExecStart` и всегда возвращает 1.
#     Приёмка здесь своя — шесть признаков, привязанных к ФАКТУ пересоздания контейнера,
#     а не к часам автомата (deploy.sh из-за шага drain работает десятки минут, и всё это
#     время старый scheduler перепарсивает дерево: условие «перечитано после T0 моих
#     часов» выполнилось бы и при упавшем выкате).
#
# Чего автомат НЕ делает: не удаляет старые деревья релизов (только предупреждает), не
# запрещает ручной выкат по слову владельца (идёт deploy.sh — пропускаем тик), не судит
# о том, собирает ли кампания данные (это утренний сторож — «зелёно, но мертво» ловит он).
#
# И ни один исход не теряется: неудачная отправка в Telegram кладёт текст в очередь,
# которую дожимает первым делом каждый следующий тик cron; если недоступна и очередь —
# автомат глушит сам себя, чтобы не действовать молча.
set -u
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

HERE=$(dirname "$(readlink -f "$0")")
# Работающая копия автомата (#1362): её md5 сверяется с релизом перед каждой доставкой, и
# при расхождении она ставит себя из релиза сама. Путь — только отсюда, без зашитого
# /usr/local/libexec: копия живёт там, куда её поставили.
SELF=$(readlink -f "${BASH_SOURCE[0]}")
md5_of(){ md5sum "$1" 2>/dev/null | cut -c1-32; }
# Сверяется то, что этот процесс РЕАЛЬНО исполняет, а не файл по пути (Astra, круг 1): экземпляр
# cron, загрузившийся до самоустановки и получивший замок после неё, иначе сверил бы уже новый
# файл и пошёл доставлять старым кодом. bash держит скрипт открытым на fd 255, и после `mv -f`
# этот дескриптор ведёт на прежний инод («… (deleted)»). env.sh читается через свой дескриптор,
# и md5 берётся с него же — ровно тот текст, что загружен в процесс.
case "$(readlink "/proc/$$/fd/255" 2>/dev/null)" in
  "$SELF"|"$SELF (deleted)") RUN_MD5=$(md5_of "/proc/$$/fd/255") ;;
  *) RUN_MD5=$(md5_of "$SELF") ;;
esac
ENV_FILE="${SOFASCORE_ENV_FILE:-/etc/data-platform/sofascore.env}"
RUN_ENV_MD5=""
if { exec {ENV_SH_FD}<"$HERE/env.sh"; } 2>/dev/null; then
  RUN_ENV_MD5=$(md5_of "/proc/$$/fd/$ENV_SH_FD")
  # shellcheck source=deploy/sofascore/env.sh
  . "/proc/$$/fd/$ENV_SH_FD"
  exec {ENV_SH_FD}<&-
else
  . "$HERE/env.sh"
fi
sofascore_load_env "$ENV_FILE" || exit 2
export SOFASCORE_ENV_FILE="$ENV_FILE"   # тот же файл читают freeze_release.sh и deploy.sh

# --- то, без чего автомат не делает ничего ------------------------------------------
STATE=${SOFASCORE_AUTO_STATE_DIR:?SOFASCORE_AUTO_STATE_DIR не задан в env-файле}
LOG=${SOFASCORE_AUTO_LOG:?SOFASCORE_AUTO_LOG не задан в env-файле}
TG_ENV=${SOFASCORE_TG_ENV:?SOFASCORE_TG_ENV не задан в env-файле}
METADB=${SOFASCORE_METADB_CONTAINER:?SOFASCORE_METADB_CONTAINER не задан в env-файле}
SCHED=${SOFASCORE_SCHEDULER_CONTAINER:?SOFASCORE_SCHEDULER_CONTAINER не задан в env-файле}
LIVE_ROOT=${SOFASCORE_RELEASE_ROOT:?SOFASCORE_RELEASE_ROOT не задан в env-файле}
SOURCE_REPO=${SOFASCORE_SOURCE_REPO:?SOFASCORE_SOURCE_REPO не задан в env-файле}
RELEASES_DIR=${SOFASCORE_RELEASES_DIR:?SOFASCORE_RELEASES_DIR не задан в env-файле}
PLATFORM_ENV=${SOFASCORE_PLATFORM_ENV_FILE:?SOFASCORE_PLATFORM_ENV_FILE не задан в env-файле}

LOCK=$STATE/sofascore-auto-deliver.lock
PENDING=$STATE/sofascore-pending-alert     # недоставленные алерты, дожимаются каждым тиком
OFF=$STATE/sofascore-auto-deliver.off      # выключатель: ставит человек или сам автомат
INFLIGHT=$STATE/sofascore-inflight         # доставка начата и ещё не закрыта
ACCEPTED=$STATE/sofascore-accepted         # sha кода, приёмку которого подтвердили
SNAPSHOT=$STATE/sofascore-rollback.env     # состояние боя до доставки: цель отката
LASTDRAIN=$STATE/last-drain.env            # доказательство учёта шага drain (#1245)
TODAY=$(date -u +%F)
# Защёлка — на целевой sha (#1980), а не на сутки: одна попытка на коммит master; новый
# коммит — новая попытка в ближайший свободный час. Путь известен после чтения master (шаг 2).
ATTEMPTED=""
# С какого момента бой не подтверждён на master (epoch): сигнал «бой отстаёт дольше суток»
# заменил суточный сигнал «окно закрылось без доставки».
BEHIND=$STATE/sofascore-behind-since
# Исход попытки — одна запись на попытку (#1265, #1362, #1980): sofascore-window-<WINDOW_ID>.env,
# WINDOW_ID = <UTC-дата>T<ЧЧММ> открытия попытки (старые записи — просто <дата>). Её читает
# утренняя сводка; серия провалов считается по этим записям. WIN — текущая открытая запись;
# это же имя автомат передаёт deploy.sh и по нему узнаёт СВОЁ доказательство учёта drain.
WIN=""

# Имена контейнеров, сервисов compose и unit'ов сторожей — те же значения, что в
# deploy.sh:53-57. Литералами: это состав контура, а не настройка машины.
GATEWAYS="sofascore_proxy_filter sofascore_gw_history sofascore_gw_players"
GATEWAY_CONTAINERS="sofascore_gw_951 sofascore_gw_history sofascore_gw_players"
WATCHDOG_UNITS="sofascore-gw-lease-watchdog.service
sofascore-gw-lease-watchdog-history.service
sofascore-gw-lease-watchdog-players.service"
POOLS="ingest_scraper_pool sofascore_history_pool sofascore_players_pool"
CORE_DAGS="dag_ingest_sofascore dag_backfill_sofascore_all_mens dag_refresh_sofascore_all_mens dag_players_sofascore_all_mens dag_sofascore_manifest_maintenance dag_sofascore_schedule_maintenance dag_replay_sofascore_raw"
HIST=dag_backfill_sofascore_all_mens
REFRESH=dag_refresh_sofascore_all_mens
DAILY=dag_ingest_sofascore
PLAYERS=dag_players_sofascore_all_mens
MAINT=dag_sofascore_manifest_maintenance
COMPACT=dag_sofascore_schedule_maintenance
REPLAY=dag_replay_sofascore_raw

# Дедлайн попытки и потолки. Переопределяются из окружения только для стенда.
# Дедлайн — ближайший запуск сбора по расписанию Airflow (dag.next_dagrun_create_after DAG не на
# паузе): актуалка, обслуживание расписаний и манифеста. История (@continuous) сюда не входит —
# её осушает шаг drain deploy.sh; dag_ingest_sofascore расписания не имеет и после вывода
# daily/tail запускается только вручную. Пересоздание контейнеров после дедлайна оборвало бы прогон.
# Полоса игроков (#1374) попадает в список, только когда её файл есть в ЖИВОМ дереве: бой на
# релизе до полосы этого DAG ещё не знает, и требование «все DAG активны» навсегда закрыло бы
# доставку первого релиза с полосой. Когда полоса в бою — как у всех: пропала, значит fail-closed.
NEXT_RUN_DAGS="dag_refresh_sofascore_all_mens dag_sofascore_schedule_maintenance dag_sofascore_manifest_maintenance"
# Не дальше 2,5 ч вперёд — длина бывшего окна 03:30–06:00: бюджет осушения deploy.sh (IDLE_WAIT)
# не больше, чем был ночью (скоупы истории 8–81 мин, p90 остатка ≈ 75 мин).
DEADLINE_MAX=${DEADLINE_MAX:-9000}
LEGACY_WINDOW_TO=0600              # дедлайн старых записей окна (до #1980): <дата> 06:00 UTC
DEPLOY_CEILING=${DEPLOY_CEILING:-3000}  # жёсткие потолки deploy.sh после drain + 30 % запаса
ACCEPT_WAIT=${ACCEPT_WAIT:-480}    # dag_dir_list_interval = 300 с, 90 с не хватало (25.08)
ACCEPT_POLL=${ACCEPT_POLL:-20}
MIN_DRAIN=${MIN_DRAIN:-900}        # меньше 15 мин на осушение — не начинаем вовсе
# Откат тоже обязан кончиться до ближайшего прогона: ожидание контура 300 с + два compose по
# 600 с + три рестарта сторожей по 60 с + приёмка 480 с = 2160 с, с запасом — 45 мин.
ROLLBACK_RESERVE=${ROLLBACK_RESERVE:-2700}
BUSY_RETRY=${BUSY_RETRY:-21600}    # rc=4: тот же sha — не раньше чем через 6 ч (каждый drain стопорит историю)
METADB_TIMEOUT=${METADB_TIMEOUT:-30}
FAIL_NIGHTS_MAX=${FAIL_NIGHTS_MAX:-3}   # провальных попыток подряд до выключателя (имя — прежнее)
HISTORY_SLOTS=${SOFASCORE_HISTORY_POOL_SLOTS:-3}
PLAYERS_SLOTS=${SOFASCORE_PLAYERS_POOL_SLOTS:-1}

# --- сообщения и маркеры -------------------------------------------------------------
log(){
  # В подменённый лог не пишем: перенаправление пошло бы ПО ссылке, а целью может
  # оказаться файл боевого дерева. Немыми не остаёмся — строка уходит в cron-лог.
  if [ -L "$LOG" ] || { [ -e "$LOG" ] && [ ! -f "$LOG" ]; }; then
    echo "$(date -u +%FT%TZ) [лог подменён] $*" >&2
    return 0
  fi
  echo "$(date -u +%FT%TZ) $*" >> "$LOG"
}
# «Обычный файл» проверяется вместе с `! -L`: `-f` идёт ПО ссылке, поэтому symlink на
# любой существующий файл иначе сходил бы за настоящий маркер.
is_plain(){ [ -f "$1" ] && [ ! -L "$1" ]; }
# «Не обычный файл» и «ничего нет» — разные новости: там, где отсутствие маркера что-то
# РАЗРЕШАЕТ, подмена молча выдавала бы себя за чистое место. Битую ссылку `-e` не видит.
odd_path(){ { [ -e "$1" ] || [ -L "$1" ]; } && ! is_plain "$1"; }
mk_marker(){
  # Проверяем ДО записи: перенаправление идёт ПО ссылке и обнуляет её цель.
  if odd_path "$1"; then log "на месте $1 не обычный файл — не пишу туда ничего"; return 1; fi
  { : > "$1"; } 2>/dev/null && is_plain "$1"
}
# Доказательство учёта из шага drain. Значения: `t` — оплаченный скоуп доехал до state.json,
# `f` — не доехал, `n/a` — платной работы в это окно не было, `unknown` — метабаза не
# ответила или по цвету задачи учёт неразличим (упавшая волна метаданных). Читаем построчно,
# а не `source`: файл лежит в каталоге состояния и исполнять его содержимое нельзя.
# Возвращаем текст для отчёта; на исход ночи это не влияет — исход решает приёмка.
read_drain_accounted(){
  local v w
  is_plain "$LASTDRAIN" || { printf 'неизвестен (файла %s нет)' "$LASTDRAIN"; return 0; }
  w=$(sed -n 's/^DRAIN_WINDOW_ID=//p' "$LASTDRAIN" 2>/dev/null | head -1)
  v=$(sed -n 's/^DRAIN_ACCOUNTED=//p' "$LASTDRAIN" 2>/dev/null | head -1)
  # Файл от чужого окна — след прошлой ночи или ручного выката: выдать его за сегодняшний
  # учёт значило бы отчитаться чужим замером.
  [ -n "$WIN" ] && [ "$w" = "$WIN" ] || { printf 'неизвестен (файл от окна %s)' "${w:--}"; return 0; }
  case "$v" in
    t) printf 'подтверждён' ;;
    f) printf 'НЕ подтверждён (оплаченный скоуп не доехал до state.json)' ;;
    n/a) printf 'платной работы в это окно не было' ;;
    unknown) printf 'неизвестен (метабаза не ответила или исход задачи неразличим)' ;;
    *) printf 'неизвестен (DRAIN_ACCOUNTED=%s)' "${v:--}" ;;
  esac
}
said_today(){ is_plain "$1"; }
mark_said(){ mk_marker "$1" || log "не смог поставить отметку $1 — сообщение повторится следующим заходом"; }
set_off(){ mk_marker "$OFF" || log "ВЫКЛЮЧАТЕЛЬ $OFF НЕ ЗАПИСАН — следующий тик не остановится"; }
# Отправляем сами и проверяем ответ API: штатный хук tg-send выходит нулём и при
# отсутствии настроек, и при упавшем curl, поэтому подтверждением доставки быть не может.
tg(){
  local text="$*" resp
  if [ ! -f "$TG_ENV" ]; then log "АЛЕРТ НЕ ДОСТАВЛЕН (нет $TG_ENV): $text"; return 1; fi
  # shellcheck disable=SC1090
  . "$TG_ENV"
  if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] || [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
    log "АЛЕРТ НЕ ДОСТАВЛЕН (нет токена/чата): $text"; return 1
  fi
  resp=$(curl -s --max-time 15 "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
    -d chat_id="${TELEGRAM_CHAT_ID}" --data-urlencode text="[$(hostname)] ${text}" 2>/dev/null)
  case "$resp" in *'"ok":true'*) return 0 ;; esac
  log "АЛЕРТ НЕ ДОСТАВЛЕН (ответ: $(printf '%s' "$resp" | head -c 200)): $text"
  return 1
}
# Возвращает 0, если сообщение ДОСТАВЛЕНО ИЛИ ГАРАНТИРОВАННО БУДЕТ доставлено — только на
# этом основании вызывающий вправе ставить суточные отметки и снимать INFLIGHT. Ни канала,
# ни очереди — функция не возвращает неудачу, а завершает работу: действовать молча нельзя.
tg_durable(){
  tg "$@" && return 0
  if ! odd_path "$PENDING" \
     && { printf '%s\n' "$*" >> "$PENDING"; } 2>/dev/null \
     && is_plain "$PENDING" && grep -qxF -e "$*" "$PENDING" 2>/dev/null; then
    log "алерт отложен в очередь ($PENDING) — дожму следующим заходом"
    return 0
  fi
  log "АЛЕРТ ПОТЕРЯН (ни Telegram, ни очередь $PENDING недоступны): $*"
  set_off
  exit 1
}
flush_pending(){
  if odd_path "$PENDING"; then
    log "ОЧЕРЕДЬ АЛЕРТОВ ПОДМЕНЕНА ($PENDING — не обычный файл): отложенное не рассылается, новое складывать некуда; глушу автомат"
    tg "🆘 SofaScore: на месте очереди алертов ($PENDING) не обычный файл — отложенные сообщения потеряны, новые складывать некуда. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    set_off
    exit 1
  fi
  { is_plain "$PENDING" && [ -s "$PENDING" ]; } || return 0
  local line kept="$PENDING.kept" failed=0
  if ! mk_marker "$kept"; then
    log "не могу создать $kept — очередь оставляю как есть, разберу позже"
    local m="$STATE/sofascore-kept-broken-$TODAY"
    if ! said_today "$m"; then
      tg "🆘 SofaScore: не могу разобрать очередь отложенных алертов ($kept не создаётся). Сообщения целы, но не рассылаются. НУЖНЫ РУКИ. Лог: $LOG" && mark_said "$m"
    fi
    return 0
  fi
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    tg "$line" && continue
    # Перенос считается удавшимся, только если строка ЧИТАЕТСЯ обратно: пустой $kept
    # выглядел бы как «всё разослано», и очередь стёрлась бы вместе с алертом.
    if ! { { printf '%s\n' "$line" >> "$kept"; } 2>/dev/null \
           && grep -qxF -e "$line" "$kept" 2>/dev/null; }; then
      failed=1
    fi
  done < "$PENDING"
  if [ "$failed" = 1 ]; then
    log "АЛЕРТ ПОТЕРЯН при разборе очереди: не могу переписать $PENDING — оставляю очередь как есть"
    rm -f "$kept" 2>/dev/null
    set_off
    exit 1
  fi
  if [ -s "$kept" ]; then
    mv -f "$kept" "$PENDING" 2>/dev/null || { log "не могу заменить $PENDING — очередь оставляю как есть"; rm -f "$kept" 2>/dev/null; }
  else
    rm -f "$kept" "$PENDING" 2>/dev/null
    log "очередь отложенных алертов разобрана"
  fi
}
lock_alert(){
  local mark="$STATE/sofascore-lock-broken-$TODAY"
  log "НЕ МОГУ ВЗЯТЬ ЗАМОК: $1 — автомат не работает"
  said_today "$mark" && return 0
  if tg "🆘 SofaScore: автомат не может взять свой замок ($1) — доставки НЕ БУДЕТ. НУЖНЫ РУКИ. Лог: $LOG"; then
    mark_said "$mark"
  fi
}

# --- разговор с контуром --------------------------------------------------------------
# Код возврата берём у `docker exec`, а не у хвоста конвейера: с `| tr` статус всегда
# нулевой, и мёртвая метабаза возвращала бы пустую строку вместо X.
metadb(){
  local out
  if ! out=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$METADB" psql -U airflow -d airflow -tA -c "$1" 2>/dev/null); then
    echo X; return
  fi
  printf '%s' "$out" | tr -d ' \r'
}
sched(){ timeout -k 5 60 docker exec "$SCHED" "$@" >> "$LOG" 2>&1; }
inspect(){ timeout -k 5 30 docker inspect "$@" 2>/dev/null; }

# --- снимок боя (цель отката) ---------------------------------------------------------
snap_get(){ sed -n "s/^$1=//p" "$SNAPSHOT" 2>/dev/null | head -1; }
# Ожидаемые слоты пула: снимок, если он есть (сверка с литералом 1/1/1 дала бы ложный откат
# после первого же расширения полосы), иначе — значения env-файла, те же, что ставит deploy.sh.
# У ingest_scraper_pool ключа нет нигде: он всегда 1, и поднятый руками пул будет читаться как
# «контракт не сошёлся» — это видно в алерте и уходит после первой же доставки со снимком.
pool_want(){  # pool_want <pool>
  local w
  w=$(snap_get "POOL_$1")
  case "$w" in ''|*[!0-9]*) ;; *) printf '%s' "$w"; return ;; esac
  case "$1" in
    sofascore_history_pool) printf '%s' "$HISTORY_SLOTS" ;;
    sofascore_players_pool) printf '%s' "$PLAYERS_SLOTS" ;;
    *) printf '1' ;;
  esac
}
RESTORE_PENDING=""
RESTORE_NOTE=""
ROLLBACK_NOTE=""
# С момента снимка и до выхода: вернуть паузы и слоты пулов к тому, что было. Это
# закрывает и штатный след deploy.sh (после выката история остаётся на паузе), и любой
# аварийный обрыв автомата.
#
# Возвращает 1, если хоть что-то не вернулось, и складывает причины в RESTORE_NOTE.
# Игнорировать это нельзя: доставка, после которой история осталась на паузе, — это
# «зелёно, но пусто». Код в бою, приёмка сошлась, а кампания стоит до утра, ровно то,
# ради чего автомат и заведён.
restore_state(){
  [ -n "$RESTORE_PENDING" ] || return 0
  RESTORE_PENDING=""
  RESTORE_NOTE=""
  local pool want desc
  for pool in $POOLS; do
    want=$(snap_get "POOL_$pool")
    [ -n "$want" ] || continue
    case "$pool" in
      ingest_scraper_pool) desc='Serialize heavy ingest scrapers (isolated sofascore stack #951)' ;;
      sofascore_history_pool) desc='SofaScore history lane' ;;
      *) desc='SofaScore players lane' ;;
    esac
    if ! sched airflow pools set "$pool" "$want" "$desc"; then
      RESTORE_NOTE="$RESTORE_NOTE пул $pool не вернулся к $want слотам;"
      log "MANUAL ACTION REQUIRED: пул $pool не вернулся к $want слотам"
    fi
  done
  restore_pause "$HIST" "$(snap_get HIST_PAUSED)"
  restore_pause "$REFRESH" "$(snap_get REFRESH_PAUSED)"
  [ -z "$RESTORE_NOTE" ]
}
# Пауза обслуживания манифеста живёт ОТДЕЛЬНО от restore_state: снимать её вправе только
# завершённая доставка или завершённый откат. EXIT-trap при незавершённом разборе INFLIGHT
# (неизвестные монты, молчащий docker) вернул бы обслуживание в работу, и следующий тик
# откатывал бы бой при живом прогоне обслуживания. Инвариант: на разрушительном пути
# обслуживание под паузой.
restore_maint(){
  local compact_want
  compact_want=$(snap_get COMPACT_PAUSED)
  if [ "$compact_want" = f ]; then
    restore_pause "$COMPACT" "$compact_want" || return 1
  fi
  local want
  want=$(snap_get MAINT_PAUSED)
  case "$want" in
    t|f) restore_pause "$MAINT" "$want" ;;
    *) [ "$(snap_get SNAPSHOT_VERSION)" = 2 ] || log "снимок старой версии: паузу $MAINT не трогаю (её не снимали)" ;;
  esac
}
restore_pause(){  # restore_pause <dag_id> <t|f>
  local dag="$1" want="$2" now
  case "$want" in t) sched airflow dags pause "$dag" ;; f) sched airflow dags unpause "$dag" ;; *) return 0 ;; esac
  now=$(metadb "SELECT is_paused FROM dag WHERE dag_id='$dag';")
  [ "$now" = "$want" ] && { log "$dag: пауза вернулась к '$want'"; return 0; }
  RESTORE_NOTE="$RESTORE_NOTE $dag остался в состоянии paused='$now' вместо '$want';"
  log "MANUAL ACTION REQUIRED: $dag paused='$now', ожидалось '$want'"
  return 1
}
trap restore_state EXIT

# --- приёмка ---------------------------------------------------------------------------
# Все монты контейнера, ведущие в каталог релизов, обязаны вести в ОДНО дерево — новое.
# `t>=min`, а не `t>0`: пустой список (контейнер лежит) иначе выглядел бы «всё в новом».
mounts_in(){  # mounts_in <контейнер> <дерево> <сколько монтов минимум>
  local out
  out=$(inspect -f '{{range .Mounts}}{{if eq .Type "bind"}}{{println .Source}}{{end}}{{end}}' "$1") || { echo X; return; }
  printf '%s\n' "$out" | awk -v root="$RELEASES_DIR/" -v new="$2" -v min="$3" '
    index($0,root)==1 { t++; if ($0!=new && index($0,new"/")!=1) b++ }
    END { print (t>=min && b==0) ? 1 : 0 }'
}
# 1 — все четыре контейнера контура смонтированы с этого дерева, 0 — нет, X — не знаю.
mounts_all_in(){  # mounts_all_in <дерево>
  local tree="$1" c want got out=1
  for c in "$SCHED" $GATEWAY_CONTAINERS; do
    case "$c" in "$SCHED") want=10 ;; *) want=1 ;; esac
    got=$(mounts_in "$c" "$tree" "$want")
    [ "$got" = X ] && { echo X; return; }
    [ "$got" = 1 ] || out=0
  done
  echo "$out"
}
# 1 — принято, 0 — не принято, X — проверить нечем (вслепую не решаем).
acceptance_seen(){  # acceptance_seen <новое дерево> <StartedAt scheduler'а>
  local new="$1" started="$2" dags errs gw n c line want got dag_sql="" dag_count=0
  for c in $CORE_DAGS; do
    # Необязательные для дерева DAG ($COMPACT — компакция расписаний, $REPLAY — перегрузка
    # raw, $PLAYERS — полоса игроков): цель отката может быть старее их появления.
    # Нет файла dags/<dag>.py в дереве —
    # приёмка этот DAG от дерева не требует; на новом дереве требует всех.
    case "$c" in "$COMPACT"|"$REPLAY"|"$PLAYERS") [ -f "$new/dags/$c.py" ] || continue ;; esac
    dag_sql="$dag_sql'$c',"
    dag_count=$(( dag_count + 1 ))
  done
  dag_sql=${dag_sql%,}
  dags=$(metadb "SELECT count(*) FROM dag WHERE dag_id IN ($dag_sql) AND is_active AND NOT has_import_errors AND last_parsed_time > TIMESTAMPTZ '$started';")
  errs=$(metadb "SELECT count(*) FROM import_error;")
  case "$dags$errs" in *X*) echo X; return ;; esac
  [ "$dags" = "$dag_count" ] || { echo 0; return; }
  [ "$errs" = 0 ] || { echo 0; return; }
  # Три шлюза ОДНИМ вызовом: `docker inspect a b c` при отсутствии имени печатает только
  # найденные и отдаёт rc=1 — «нет контейнера» иначе было бы неотличимо от «упал docker».
  # Метка проекта обязательна: рядом живёт ЧУЖОЙ контейнер, буквально названный
  # sofascore_proxy_filter (проект dpf-whoscored-merge), и он тоже healthy.
  # shellcheck disable=SC2086
  gw=$(inspect -f '{{.State.Health.Status}} {{.HostConfig.Memory}} {{index .Config.Labels "com.docker.compose.project"}}' $GATEWAY_CONTAINERS) || { echo X; return; }
  n=0
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    n=$(( n + 1 ))
    [ "$line" = "healthy 1073741824 sofascore-gw" ] || { echo 0; return; }
  done <<< "$gw"
  [ "$n" = 3 ] || { echo 0; return; }
  # Монты И scheduler'а, И трёх шлюзов: половинчатый выкат (scheduler на новом дереве,
  # шлюзы на старом) иначе прошёл бы приёмку.
  got=$(mounts_all_in "$new")
  [ "$got" = X ] && { echo X; return; }
  [ "$got" = 1 ] || { echo 0; return; }
  # Слоты сверяем со СНИМКОМ, а не с литералом 1/1/1: первое же расширение полосы дало бы
  # ложный откат.
  for c in $POOLS; do
    got=$(metadb "SELECT slots FROM slot_pool WHERE pool='$c';")
    [ "$got" = X ] && { echo X; return; }
    [ "$got" = "$(pool_want "$c")" ] || { echo 0; return; }
  done
  # Сторожа: Type=simple + Restart=always означают, что `is-active` отвечает active сразу
  # после exec, а MainPID меняется — /proc читаем каждый раз заново, не по кэшу.
  while IFS= read -r line; do
    [ "$(timeout -k 5 20 systemctl show -p ActiveState --value "$line" 2>/dev/null)" = active ] || { echo 0; return; }
    c=$(timeout -k 5 20 systemctl show -p MainPID --value "$line" 2>/dev/null)
    case "$c" in ''|0|*[!0-9]*) echo 0; return ;; esac
    tr '\0' ' ' < "/proc/$c/cmdline" 2>/dev/null | grep -qF -- "--expected-mount $new" || { echo 0; return; }
  done <<< "$WATCHDOG_UNITS"
  echo 1
}

# Единственный источник истины о бое — env-файл контура; deploy.sh перепинывает его ДО
# пересоздания контейнеров, поэтому обрыв между этими шагами оставляет env на новом дереве
# при контейнерах на старом. Возврат трёх строк — первый шаг любого отката, и он всегда
# сверяется перечитыванием: без сверки корня «откат» пересоздал бы контейнеры обратно на
# НОВОЕ дерево, то есть доставил бы; без сверки артефакта старые контейнеры поднялись бы с
# чужим или пустым бюджетом, а приёмка env-файл не читает и такого не заметила бы.
env_file_value(){ sed -n "s/^$1=//p" "$ENV_FILE" 2>/dev/null | head -1; }
# Снимок — единственная цель отката, и неполный снимок опаснее отсутствующего: пустые
# OLD_ARTIFACT_HOST/ID выглядели бы «успешно восстановленными», а старые контейнеры
# поднялись бы с пустым пином бюджета (для compose это fail-closed переменная).
snapshot_ok(){
  local p v
  for v in OLD_RELEASE_ROOT NEW_RELEASE_ROOT OLD_ARTIFACT_HOST OLD_ARTIFACT_ID; do
    [ -n "$(snap_get "$v")" ] || { log "снимок отката неполон: нет $v"; return 1; }
  done
  case "$(snap_get HIST_PAUSED)$(snap_get REFRESH_PAUSED)" in
    tt|tf|ft|ff) ;;
    *) log "снимок отката неполон: паузы кампаний не прочитаны"; return 1 ;;
  esac
  # Снимок версии 2 обязан помнить и обслуживание манифеста: deploy.sh паузит его на весь
  # выкат, а вернуть обязан автомат. Ответ X (метабаза молчала) — снимок негоден, как и
  # непрочитанные паузы кампаний. Снимок без версии — старый: обслуживание он не паузил.
  if [ "$(snap_get SNAPSHOT_VERSION)" = 2 ]; then
    case "$(snap_get MAINT_PAUSED)" in
      t|f) ;;
      *) log "снимок отката неполон: пауза $MAINT не прочитана"; return 1 ;;
    esac
  fi
  case "$(snap_get COMPACT_PAUSED)" in
    t|f|'') ;;
    *) log "снимок отката неполон: пауза $COMPACT не прочитана"; return 1 ;;
  esac
  for p in $POOLS; do
    case "$(snap_get "POOL_$p")" in
      ''|*[!0-9]*) log "снимок отката неполон: слоты пула $p не число"; return 1 ;;
    esac
  done
  return 0
}
repin_env_to_old(){  # repin_env_to_old <старое дерево>
  local old="$1" root host id ok=1
  snapshot_ok || return 1
  # Коды возврата каждой правки важны: отсутствующая строка KEY= даёт rc=2, и без проверки
  # «откат» шёл бы дальше с непереписанным пином.
  sofascore_set_env_var "$ENV_FILE" SOFASCORE_RELEASE_ROOT "$old" || ok=0
  sofascore_set_env_var "$ENV_FILE" SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST "$(snap_get OLD_ARTIFACT_HOST)" || ok=0
  sofascore_set_env_var "$ENV_FILE" SOFASCORE_PROXY_BUDGET_ARTIFACT_ID "$(snap_get OLD_ARTIFACT_ID)" || ok=0
  # #2182: загрузка обязана быть проверена явно. Раньше её код возврата игнорировался,
  # и при совпавших полях ФАЙЛА функция возвращала успех — откат шёл пересоздавать
  # контейнеры на незагруженном/битом env (например, при невыводимой ревизии evidence).
  sofascore_load_env "$ENV_FILE" || { log "env-файл после перепина НЕ ЗАГРУЖАЕТСЯ — контейнеры не трогаю"; return 1; }
  # Сверяемся с ФАЙЛОМ, а не с переменными оболочки: sofascore_load_env снимает только те
  # ключи, что есть в файле, поэтому ИСЧЕЗНУВШАЯ строка оставила бы в памяти прежнее
  # значение и проверка прошла бы на устаревших данных, ничего не заметив.
  root=$(env_file_value SOFASCORE_RELEASE_ROOT)
  host=$(env_file_value SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST)
  id=$(env_file_value SOFASCORE_PROXY_BUDGET_ARTIFACT_ID)
  if [ "$ok" = 1 ] && [ "$root" = "$old" ] \
     && [ "$host" = "$(snap_get OLD_ARTIFACT_HOST)" ] \
     && [ "$id" = "$(snap_get OLD_ARTIFACT_ID)" ]; then
    return 0
  fi
  log "ENV-ФАЙЛ НЕ ВЕРНУЛСЯ К СНИМКУ (корень='$root', артефакт='$host', id='$id') — контейнеры не трогаю"
  return 1
}

# --- откат комплектом -------------------------------------------------------------------
# Best-effort: шаги выполняются, даже если предыдущий не удался. Исход решается ТОЛЬКО
# подтверждением теми же шестью признаками против старого дерева, а не кодами возврата.
rollback_to_old(){  # rollback_to_old <старое дерево> <StartedAt scheduler'а до отката>
  local old="$1" started_before="$2" c left seen tries deadline busy_now compact_pause compact_busy
  set +e
  # Улики до отката: --force-recreate сносит контейнеры вместе с логами.
  for c in "$SCHED" $GATEWAY_CONTAINERS; do
    echo "--- docker logs $c --tail 200 ---" >> "$LOG"
    timeout -k 5 60 docker logs "$c" --tail 200 >> "$LOG" 2>&1
  done
  repin_env_to_old "$old" || return 1
  # Возврат пауз и слотов (ниже, restore_state) — часть исхода отката, а не побочный шаг:
  # бой на старом дереве при остановленной кампании — это «зелёно, но пусто». Ответ несёт
  # RESTORE_NOTE, его читают обе ветки «откат подтверждён».
  # Пересоздание scheduler'а обрывает любой идущий таск: второй раз за ночь этого делать
  # нельзя не глядя. Ждём освобождения контура, но НЕ бесконечно: бой, оставшийся на
  # непринятом дереве, хуже оборванного прогона. Если ждать не дождались — откатываем всё
  # равно и говорим об этом в алерте, а не молчим.
  ROLLBACK_NOTE=""
  # Откат ПЕРЕСОЗДАЁТ контейнеры: обслуживание манифеста обязано стоять на паузе и здесь,
  # независимо от того, кто её снял (идемпотентно; свой прогон обслуживания оборвался бы).
  sched airflow dags pause "$MAINT"
  compact_pause=$(metadb "SELECT is_paused FROM dag WHERE dag_id='$COMPACT';")
  case "$compact_pause" in
    t|f) sched airflow dags pause "$COMPACT"
      [ "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$COMPACT';")" = t ] || return 1 ;;
    '') ;;  # First release: DAG is not registered on the old tree.
    *) return 1 ;;
  esac
  # Результат проверяем: без паузы прогон обслуживания стартует между проверкой «контур
  # свободен» и пересозданием контейнеров — и будет оборван молча, а откат отчитается как
  # штатный (Sol круг 2). Откат из-за этого не отменяем: бой на непринятом дереве хуже.
  if [ "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$MAINT';")" != t ]; then
    ROLLBACK_NOTE="$ROLLBACK_NOTE ВНИМАНИЕ: $MAINT не встал на паузу перед откатом — его прогон мог попасть под пересоздание контейнеров."
    log "ОТКАТ БЕЗ ПАУЗЫ ОБСЛУЖИВАНИЯ: $MAINT не запаузился"
  fi
  left=$(( ${ROLLBACK_IDLE_WAIT:-300} ))
  while [ "$left" -gt 0 ] && [ "$(contour_busy)" != 0 ]; do sleep 30; left=$(( left - 30 )); done
  busy_now=$(contour_busy)
  if [ "$busy_now" != 0 ]; then
    ROLLBACK_NOTE="$ROLLBACK_NOTE ВНИМАНИЕ: откат пересоздавал контейнеры при непустом контуре (dag_run в работе: '$busy_now') — идущий прогон дейли/актуалки/полосы игроков/обслуживания оборван, его трафик оплачен впустую."
    log "ОТКАТ ПРИ ЗАНЯТОМ КОНТУРЕ (dag_run: '$busy_now') — идущий прогон будет оборван"
  fi
  compact_busy=$(metadb "SELECT count(*) FROM dag_run WHERE dag_id='$COMPACT' AND state IN ('queued','running');")
  [ "$compact_busy" = 0 ] || { log "откат отложен: $COMPACT ещё работает или метабаза недоступна"; return 1; }
  SOFASCORE_RELEASE_ROOT="$old" \
  SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST="$(snap_get OLD_ARTIFACT_HOST)" \
  SOFASCORE_PROXY_BUDGET_ARTIFACT_ID="$(snap_get OLD_ARTIFACT_ID)" \
  timeout -k 30 600 docker compose -p sofascore-airflow -f "$old/deploy/sofascore/airflow.compose.yaml" \
    --env-file "$PLATFORM_ENV" --env-file "$ENV_FILE" \
    up -d --no-deps --force-recreate airflow-scheduler >> "$LOG" 2>&1
  # shellcheck disable=SC2086
  SOFASCORE_RELEASE_ROOT="$old" \
  SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST="$(snap_get OLD_ARTIFACT_HOST)" \
  SOFASCORE_PROXY_BUDGET_ARTIFACT_ID="$(snap_get OLD_ARTIFACT_ID)" \
  timeout -k 30 600 docker compose -p sofascore-gw -f "$old/deploy/sofascore/gateway.compose.yaml" \
    --project-directory "$old" \
    --env-file "$PLATFORM_ENV" --env-file "$ENV_FILE" \
    up -d --no-deps --force-recreate $GATEWAYS >> "$LOG" 2>&1
  while IFS= read -r c; do
    timeout -k 5 60 systemctl restart "$c" >> "$LOG" 2>&1
  done <<< "$WATCHDOG_UNITS"
  restore_state
  # Откат завершён — обслуживание возвращается в то состояние, в каком было до доставки.
  restore_maint
  deadline=$(( $(date -u +%s) + ACCEPT_WAIT ))
  tries=$(( ACCEPT_WAIT / ACCEPT_POLL + 1 ))
  while :; do
    seen=$(acceptance_rollback "$old" "$started_before")
    [ "$seen" = 1 ] && return 0
    tries=$(( tries - 1 ))
    [ "$tries" -le 0 ] && break
    [ "$(date -u +%s)" -ge "$deadline" ] && break
    sleep "$ACCEPT_POLL"
    # Ещё раз ПОСЛЕ сна: перешагнув потолок во сне, цикл успел бы начать новый заход
    # приёмки — десяток внешних вызовов с таймаутами 20–30 с каждый.
    [ "$(date -u +%s)" -ge "$deadline" ] && break
  done
  return 1
}
# У отката тот же шестипризнаковый критерий, только дерево — старое, а «контейнер
# пересоздан» считается от StartedAt, который был ДО отката.
acceptance_rollback(){
  local started
  started=$(inspect -f '{{.State.StartedAt}}' "$SCHED") || { echo X; return; }
  [ -n "$started" ] && [ "$started" != "$2" ] || { echo 0; return; }
  acceptance_seen "$1" "$started"
}
contour_busy(){
  # Историю сюда НЕ включаем: ею занимается шаг drain внутри deploy.sh. Ручной ingest
  # ($DAILY) — включаем: пересоздание scheduler'а оборвало бы его прогон. Полосу игроков
  # (#1374) — тоже: динамическая доставка не должна обрывать её активный или ручной DagRun.
  metadb "SELECT count(*) FROM dag_run WHERE dag_id IN ('$DAILY','$REFRESH','$MAINT','$COMPACT','$PLAYERS') AND state IN ('queued','running');"
}

# --- дедлайн попытки (#1980) -------------------------------------------------------------
# Выставляет now и deadline = min(ближайший запуск сбора по расписанию, now + DEADLINE_MAX).
# 1 — метабаза не ответила: дедлайна нет, тик пропускается (это не провал попытки).
set_deadline(){
  local d nxt dag_sql="" dag_count=0
  for d in $NEXT_RUN_DAGS "$PLAYERS"; do
    [ "$d" = "$PLAYERS" ] && [ ! -f "$LIVE_ROOT/dags/$PLAYERS.py" ] && continue
    dag_sql="$dag_sql'$d',"
    dag_count=$(( dag_count + 1 ))
  done
  dag_sql=${dag_sql%,}
  now=$(date -u +%s)
  # Fail-closed: DAG пропал из метабазы (или неактивен) или у работающего DAG не вычислен следующий запуск —
  # дедлайна нет (-1), тик пропускается. 0 — все на паузе, расписанных запусков нет.
  nxt=$(metadb "SELECT CASE WHEN count(*) FILTER (WHERE is_active) < $dag_count OR count(*) FILTER (WHERE NOT is_paused AND next_dagrun_create_after IS NULL) > 0 THEN -1 ELSE coalesce(min(extract(epoch FROM next_dagrun_create_after)) FILTER (WHERE NOT is_paused), 0)::bigint END FROM dag WHERE dag_id IN ($dag_sql);")
  case "$nxt" in ''|*[!0-9]*) return 1 ;; esac
  deadline=$(( now + DEADLINE_MAX ))
  if [ "$nxt" != 0 ] && [ $(( nxt - ROLLBACK_RESERVE )) -lt "$deadline" ]; then
    deadline=$(( nxt - ROLLBACK_RESERVE ))
  fi
  return 0
}
# Бой не подтверждён на master дольше суток — одна новость в сутки, на все причины сразу
# (master недоступен, контур занят, попытка провалилась). Отсчёт — с первого тика, увидевшего
# расхождение; бой = master его сбрасывает.
announce_behind(){  # announce_behind <текст>
  local since
  if ! is_plain "$BEHIND"; then
    { printf '%s\n' "$(date -u +%s)" > "$BEHIND"; } 2>/dev/null || log "не смог записать $BEHIND"
    return 0
  fi
  since=$(head -1 "$BEHIND" 2>/dev/null)
  case "$since" in ''|*[!0-9]*) return 0 ;; esac
  [ "$(( $(date -u +%s) - since ))" -ge 86400 ] || return 0
  said_today "$STATE/sofascore-window-missed-$TODAY" && return 0
  tg_durable "$1"
  mark_said "$STATE/sofascore-window-missed-$TODAY"
}

# --- запись попытки (#1265 по плану 1245 §3.3, #1362, #1980) ----------------------------------
# Одна запись на попытку: открывается тиком, который начинает попытку (цель есть, контур
# свободен, запаса хватает), со своим дедлайном в поле DEADLINE (epoch); закрывается, когда
# доставка завершена или эта попытка кончилась. Временные сбои до защёлки ATTEMPTED запись не
# закрывают — пишутся в LAST_REASON, следующий тик до DEADLINE может доставить; после
# DEADLINE запись закрывает close_overdue_windows. Уведомлений внутри записи нет: tg_durable
# умеет делать exit 1 и оборвал бы откат. Читается построчно, не `source`.
window_file(){ printf '%s/sofascore-window-%s.env' "$STATE" "$1"; }
win_get(){ sed -n "s/^$2=//p" "$(window_file "$1")" 2>/dev/null | head -1; }
win_closed(){ [ -n "$(win_get "$1" OUTCOME)" ]; }
# Дедлайн записи: поле DEADLINE; у старой записи (id = дата, до #1980) — 06:00 UTC той даты.
window_deadline(){
  local d
  d=$(win_get "$1" DEADLINE)
  case "$d" in ''|*[!0-9]*) ;; *) printf '%s' "$d"; return 0 ;; esac
  case "$1" in
    [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) date -u -d "$1 ${LEGACY_WINDOW_TO:0:2}:${LEGACY_WINDOW_TO:2:2}" +%s ;;
    *) return 1 ;;
  esac
}
# Самая свежая открытая запись (старого или нового формата) — продолжение прерванной попытки
# (самоустановка автомата, сбой заморозки) или чужой незакрытый след.
latest_open_window(){
  local -a recs=("$STATE"/sofascore-window-*.env)
  local i id
  for (( i=${#recs[@]}-1; i>=0; i-- )); do
    is_plain "${recs[$i]}" || continue
    id=${recs[$i]##*/sofascore-window-}; id=${id%.env}
    win_closed "$id" || { printf '%s' "$id"; return 0; }
  done
}
# Новая запись на попытку: id = <UTC-дата>T<ЧЧММ>; занятое имя (ручной повтор в ту же минуту)
# не переписывается — берётся с секундами.
window_open(){  # window_open <TARGET> — выставляет WIN
  local id
  id=$(date -u +%FT%H%M)
  { is_plain "$(window_file "$id")" || odd_path "$(window_file "$id")"; } && id=$(date -u +%FT%H%M%S)
  win_write "$id" "WINDOW_ID=$id" "LIVE=${LIVE:--}" "TARGET=$1" "SCRIPT_SHA=$(script_sha)" \
    "OPENED_AT=$(date -u +%FT%TZ)" "DEADLINE=$deadline" "LAST_REASON=" || return 1
  WIN=$id
}
# win_write <id> KEY=VAL… — поля заменяются, остальные сохраняются; атомарно (tmp + mv).
win_write(){
  local id="$1" f tmp kv keys=""
  shift
  f=$(window_file "$id"); tmp="$f.tmp"
  if odd_path "$f" || odd_path "$tmp"; then
    log "на месте записи окна $f не обычный файл — не пишу туда ничего"
    return 1
  fi
  for kv in "$@"; do keys="$keys|${kv%%=*}"; done
  if {
       if is_plain "$f"; then grep -vE "^(${keys#|})=" "$f" || true; fi
       for kv in "$@"; do printf '%s\n' "${kv//$'\n'/ }"; done
     } > "$tmp" 2>/dev/null && mv -f "$tmp" "$f" 2>/dev/null; then
    return 0
  fi
  rm -f "$tmp" 2>/dev/null
  log "ЗАПИСЬ ОКНА $f НЕ ЗАПИСАНА"
  return 1
}
script_sha(){ sha256sum "$SELF" 2>/dev/null | cut -c1-64; }
# Пока попытка открытой записи не начата (нет ATTEMPT_AT), обновить её цель: `-` — бой = master,
# `?` — master недоступен или бой на master не проверен, sha — цель. Записи нет — нечего.
window_touch(){  # window_touch <TARGET> <LAST_REASON>
  [ -n "$WIN" ] || return 0
  win_closed "$WIN" && return 0
  [ -n "$(win_get "$WIN" ATTEMPT_AT)" ] && return 0
  # Пустая причина при той же цели не стирает прошлый сбой: «сбой заморозки → следующий тик
  # доставил» обязан остаться виден в записи. Сменилась цель — старая причина к ней не относится.
  if [ -z "$2" ] && [ "$(win_get "$WIN" TARGET)" = "$1" ]; then
    win_write "$WIN" "LIVE=${LIVE:--}"
    return
  fi
  win_write "$WIN" "LIVE=${LIVE:--}" "TARGET=$1" "LAST_REASON=$2"
}
# Временный сбой при открытой записи: она остаётся открытой, причина — в LAST_REASON.
window_note(){  # window_note <причина>
  [ -n "$WIN" ] || return 0
  is_plain "$(window_file "$WIN")" || return 0
  win_closed "$WIN" && return 0
  win_write "$WIN" "LAST_REASON=$1"
}
# Сбой до защёлки повторяется каждым свободным тиком до DEADLINE записи: в Telegram — только
# первый раз подряд (та же причина уже в LAST_REASON — молчим), в запись — всегда.
note_and_tell(){  # note_and_tell <причина> <сообщение>
  [ -n "$WIN" ] && [ "$(win_get "$WIN" LAST_REASON)" = "$1" ] || tg_durable "$2"
  window_note "$1"
}
# Серия провалов из записей: подряд идущие failed от самой свежей назад; delivered обрывает
# счёт; unknown / needs-hands / no-target / busy и открытые записи пропускаются. Имена
# записей сортируются по времени в обоих форматах (<дата> < <дата>T<ЧЧММ>).
fail_streak(){
  local -a recs=("$STATE"/sofascore-window-*.env)
  local i o n=0
  for (( i=${#recs[@]}-1; i>=0; i-- )); do
    is_plain "${recs[$i]}" || continue
    o=$(sed -n 's/^OUTCOME=//p' "${recs[$i]}" 2>/dev/null | head -1)
    case "$o" in
      failed) n=$(( n + 1 )) ;;
      delivered) break ;;
    esac
  done
  echo "$n"
}
# Закрыть запись окна. 0 — закрыта сейчас, 2 — уже была закрыта (no-op со строкой в лог),
# 1 — записать не удалось. force — только разбору INFLIGHT того же окна (§3.3).
window_close(){  # window_close <id> <OUTCOME> <REASON> <RESTORED t|f> [force]
  local id="$1" outcome="$2" reason="$3" restored="$4" force="${5:-}" f acc dw line n
  f=$(window_file "$id")
  if win_closed "$id" && [ -z "$force" ]; then
    log "окно $id уже закрыто ($(win_get "$id" OUTCOME)) — повторное закрытие ($outcome: $reason) пропущено"
    return 2
  fi
  local -a kv=("OUTCOME=$outcome" "REASON=$reason" "RESTORED=$restored")
  is_plain "$f" || kv=("WINDOW_ID=$id" "LIVE=${LIVE:--}" "TARGET=${WANT:-?}" "SCRIPT_SHA=$(script_sha)" \
    "OPENED_AT=$(date -u +%FT%TZ)" "DEADLINE=${deadline:-}" "LAST_REASON=" "${kv[@]}")
  # Доказательство учёта drain — только своего окна: чужое (прошлая ночь, ручной выкат)
  # выдало бы чужой замер за свой.
  acc=unknown
  dw=$(sed -n 's/^DRAIN_WINDOW_ID=//p' "$LASTDRAIN" 2>/dev/null | head -1)
  if is_plain "$LASTDRAIN" && [ "$dw" = "$id" ]; then
    acc=$(sed -n 's/^DRAIN_ACCOUNTED=//p' "$LASTDRAIN" 2>/dev/null | head -1)
    acc=${acc:-unknown}
    while IFS= read -r line; do
      case "$line" in DRAIN_[A-Z_]*=*) kv+=("$line") ;; esac
    done < "$LASTDRAIN"
  fi
  kv+=("ACCOUNTED=$acc" "CLOSED_AT=$(date -u +%FT%TZ)")
  win_write "$id" "${kv[@]}" || return 1
  n=$(fail_streak)
  log "ИТОГ ПОПЫТКИ $id: цель $(win_get "$id" TARGET | head -c 8), исход $outcome ($reason), учёт $acc, контур $restored, провальных попыток подряд $n из $FAIL_NIGHTS_MAX"
  return 0
}
# Исход needs-hands (автомат выключен) — в запись разбираемой доставки, в открытую запись тика
# или, если её нет, в новую: выключатель — новость для утренней сводки в любой час.
hands_close(){  # hands_close <id|""> <причина> <RESTORED>
  local id="${1:-$WIN}"
  [ -n "$id" ] || id=$(date -u +%FT%H%M)
  window_close "$id" needs-hands "$2" "$3" "${4:-}"
}
# После закрытия записи failed вызывающая сторона дописывает хвост к своему сообщению;
# на пороге серии — выключатель.
streak_tail(){
  local n
  n=$(fail_streak)
  if [ "$n" -ge "$FAIL_NIGHTS_MAX" ]; then
    set_off
    printf ' Провал %s из %s подряд. Больше не пробую — автомат заглушен, снять %s после разбора.' "$n" "$FAIL_NIGHTS_MAX" "$OFF"
  else
    printf ' Провал %s из %s подряд.' "$n" "$FAIL_NIGHTS_MAX"
  fi
}
# Просроченное закрытие (только файловая запись; идёт до выключателя): открытая запись с
# прошедшим дедлайном (поле DEADLINE; у старых записей — 06:00 их даты) и без INFLIGHT своей
# попытки. Отсутствие записи — не новость (#1980): попытка открывается только при цели и
# свободном контуре; отставание боя от master сторожит announce_behind.
close_overdue_windows(){
  local f id now_s infl="" last tgt why
  now_s=$(date -u +%s)
  is_plain "$INFLIGHT" && infl=$(snap_get WINDOW_ID)
  for f in "$STATE"/sofascore-window-*.env; do
    is_plain "$f" || continue
    id=${f##*/sofascore-window-}; id=${id%.env}
    win_closed "$id" && continue
    [ "$now_s" -gt "$(window_deadline "$id" 2>/dev/null || echo 9999999999)" ] || continue
    [ "$id" = "$infl" ] && continue
    last=$(win_get "$id" LAST_REASON)
    if [ "$(win_get "$id" DELIVERY_PHASE)" = finishing ]; then
      window_close "$id" unknown "обрыв между снятием маркера доставки и записью исхода" t
      continue
    fi
    tgt=$(win_get "$id" TARGET)
    case "$tgt" in
      -) window_close "$id" no-target "бой = master, доставлять нечего" t ;;
      '?'|'') window_close "$id" unknown "master недоступен или бой не проверен${last:+: $last}" t ;;
      *)
        if window_close "$id" failed "окно истекло: ${last:-причина не записана}" t; then
          why=$(streak_tail)
          is_plain "$OFF" && tg_durable "⛔ SofaScore: попытка $id закрылась без доставки ${tgt:0:8} (${last:-причина не записана}).$why Лог: $LOG"
        fi ;;
    esac
  done
}

# --- автомат = артефакт релиза (#1362) -----------------------------------------------------
# Атомарно рядом с целью: tmp + chmod + mv -f. Работающий bash держит старый инод и
# дочитывает старую копию; следующий тик cron идёт уже новой. 0 — только при совпавшем md5.
install_copy(){  # install_copy <источник> <цель>
  local src="$1" dst="$2" tmp
  tmp="$(dirname "$dst")/.$(basename "$dst").install-tmp"
  rm -f "$tmp" 2>/dev/null
  { [ -e "$tmp" ] || [ -L "$tmp" ]; } && return 1
  if cp "$src" "$tmp" 2>/dev/null && chmod 0755 "$tmp" 2>/dev/null && mv -f "$tmp" "$dst" 2>/dev/null \
     && [ "$(md5_of "$dst")" = "$(md5_of "$src")" ]; then
    return 0
  fi
  rm -f "$tmp" 2>/dev/null
  return 1
}
# Сверка работающей копии (auto_deliver.sh и env.sh рядом с ней) с замороженным релизом.
# Совпало — тик идёт дальше. Не совпало впервые для этого релиза — ставим копию из релиза и
# выходим без защёлки: следующий тик (≤ 5 мин) доставит уже новой копией. Не совпало после
# установки или установить не удалось — красный маркер и ночь без доставки: смешанные
# версии автомата и рецепта небезопасны (план 1245 §3.4).
ensure_automat_matches_release(){  # ensure_automat_matches_release <дерево релиза>
  local new="$1" sha8=${WANT:0:8} m_run m_env d_run d_env r_run r_env marker ok=1 why
  # m_* — что исполняет этот процесс (снято при старте), d_* — что лежит на диске сейчас.
  m_run=$RUN_MD5; m_env=$RUN_ENV_MD5
  d_run=$(md5_of "$SELF"); d_env=$(md5_of "$HERE/env.sh")
  r_run=$(md5_of "$new/deploy/sofascore/auto_deliver.sh"); r_env=$(md5_of "$new/deploy/sofascore/env.sh")
  if [ -n "$r_run" ] && [ -n "$r_env" ] && [ "$m_run" = "$r_run" ] && [ "$m_env" = "$r_env" ]; then
    log "автомат сверен с релизом $sha8: auto_deliver.sh $m_run, env.sh $m_env"
    win_write "$WIN" "AUTOMAT=ok" || true
    return 0
  fi
  # На диске уже релиз, а этот экземпляр загружен раньше замены: доставлять им нельзя, ставить
  # нечего. Выходим без защёлки и без отметок — следующий тик cron пойдёт копией с диска.
  if [ -n "$r_run" ] && [ -n "$r_env" ] && [ "$d_run" = "$r_run" ] && [ "$d_env" = "$r_env" ]; then
    log "работающий экземпляр автомата старше копии на диске (исполняется ${m_run:-?}/${m_env:-?}, на диске релиз $sha8) — тик без доставки, следующий пойдёт новой копией"
    win_write "$WIN" "LAST_REASON=экземпляр автомата старше копии на диске — доставка следующим тиком" || true
    exit 0
  fi
  if [ -z "$r_run" ] || [ -z "$r_env" ]; then
    why="в релизе нет deploy/sofascore/auto_deliver.sh или env.sh"
  else
    why="самообновление автомата из master отключено по контракту Safe Auto-Deliver; обновите установленную копию вручную"
  fi
  log "АВТОМАТ ≠ РЕЛИЗ $sha8: auto_deliver.sh ${m_run:-?} против ${r_run:-нет}, env.sh ${m_env:-?} против ${r_env:-нет} — $why; доставки ${sha8} не будет"
  mk_marker "$STATE/sofascore-automat-mismatch-$TODAY" || log "не смог поставить красный маркер sofascore-automat-mismatch-$TODAY"
  mk_marker "$ATTEMPTED" || log "не смог поставить защёлку $ATTEMPTED"
  win_write "$WIN" "AUTOMAT=mismatch" || true
  window_close "$WIN" failed "автомат ≠ релиз: $why" t
  why="$why.$(streak_tail)"
  tg_durable "⛔ SofaScore: работающая копия автомата ($SELF) не совпадает с релизом $sha8 по md5 — $why Доставки $sha8 не будет (защёлка на этот sha): смешанные версии автомата и рецепта небезопасны. Лечение — установка копии по рунбуку под замком автомата. Лог: $LOG"
  exit 0
}

# ---- 0. Каталог состояния ---------------------------------------------------------------
# НЕ создаём: `mkdir -p` означал бы, что потеря каталога незаметна — вместе с ним исчезают
# маркер незакрытой доставки, снимок отката и выключатель.
if [ -L "$STATE" ] || [ ! -d "$STATE" ]; then
  log "КАТАЛОГ СОСТОЯНИЯ $STATE НЕ НА МЕСТЕ (ссылка или не каталог) — не трогаю ничего"
  said="$(dirname "$LOG")/sofascore-state-broken-$TODAY"
  if ! is_plain "$said"; then
    tg "🆘 SofaScore: каталог состояния автомата ($STATE) — ссылка или его нет. Замок, маркеры, снимок отката и очередь ушли бы в чужое место. Автомат не делает НИЧЕГО и заглушить себя не может — выключатель лежит там же. НУЖНЫ РУКИ. Лог: $LOG" \
      && { mk_marker "$said" || true; }
  fi
  exit 1
fi

# ---- 0а. Собственный лог -----------------------------------------------------------------
# В лог перенаправляется вывод freeze_release.sh и deploy.sh: подменённый путь означает,
# что чужой файл (вплоть до файла боевого дерева) будет исписан выводом выката.
if odd_path "$LOG"; then
  echo "$(date -u +%FT%TZ) НА МЕСТЕ ЛОГА $LOG НЕ ОБЫЧНЫЙ ФАЙЛ — глушу автомат" >&2
  tg "🆘 SofaScore: на месте лога автомата ($LOG) не обычный файл — вывод выката ушёл бы по ссылке в чужой файл. Ничего не делаю. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора."
  set_off
  exit 1
fi

# ---- 0б. Обобщённый гейт подмены ----------------------------------------------------------
# У каждого своего пути ровно одно законное состояние: «обычный файл» или «ничего нет».
# Symlink принимает запись с нулевым кодом и читается пустым; каталог рвёт перенаправление;
# FIFO вешает чтение навсегда вместе с замком. Любой из них — руки, а не «маркера нет».
for p in "$LOCK" "$PENDING" "$OFF" "$INFLIGHT" "$ACCEPTED" "$SNAPSHOT" "$LASTDRAIN" "$BEHIND" \
         "$STATE"/sofascore-auto-deliver-attempted-* "$STATE"/sofascore-window-*.env; do
  if odd_path "$p"; then
    log "НА МЕСТЕ $p НЕ ОБЫЧНЫЙ ФАЙЛ — состояние автомата недостоверно, глушу"
    tg "🆘 SofaScore: на месте $p не обычный файл — понять состояние автомата нельзя, писать туда опасно. Ничего не делаю. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    set_off
    exit 1
  fi
done

# ---- 0в. Замок ---------------------------------------------------------------------------
# Один экземпляр: доставка идёт десятки минут, cron будит каждые 5.
if ! { exec 9>"$LOCK"; } 2>/dev/null; then
  lock_alert "не могу открыть замок $LOCK"
  exit 1
fi
# Не всякий ненулевой код flock — конкуренция. Ровно 1 означает «замок занят», и только он
# оправдывает молчаливый выход; любой другой код — поломка.
flock -n 9; frc=$?
if [ "$frc" != 0 ]; then
  [ "$frc" = 1 ] && exit 0
  log "flock отказал кодом $frc — это не конкуренция"
  lock_alert "flock отказал кодом $frc (не конкуренция)"
  exit 1
fi

# ---- 0в2. Замок выката --------------------------------------------------------------------
# Один протокол на автомат и ручной deploy.sh. Раньше здесь стоял `pgrep deploy.sh`: между
# «процесса нет» и первым изменением контура помещался целый чужой выкат, а обратной проверки
# у deploy.sh не было вовсе. Замок берётся ДО разбора незакрытой доставки и держится весь тик
# (снимок, заморозка, выкат, приёмка, восстановление, откат) — освобождается выходом процесса.
sofascore_take_deploy_lock 8; drc=$?
if [ "$drc" != 0 ]; then
  if [ "$drc" = 1 ]; then
    log "идёт другой выкат (замок ${SOFASCORE_DEPLOY_LOCK:-?}) — пропускаем тик"
    exit 0
  fi
  log "ЗАМОК ВЫКАТА НЕ БЕРЁТСЯ (${SOFASCORE_DEPLOY_LOCK:-?}) — это не конкуренция"
  lock_alert "замок выката ${SOFASCORE_DEPLOY_LOCK:-?} не берётся (код $drc)"
  exit 1
fi
# Ручной выкат мог закончиться между первым чтением env-файла и захватом замка: под замком
# перечитываем его и пересчитываем производные значения — иначе снимок отката указал бы на
# дерево, которого в бою уже нет.
LOCK_PATH_BEFORE=${SOFASCORE_DEPLOY_LOCK:-}
sofascore_load_env "$ENV_FILE" || exit 2
LIVE_ROOT=${SOFASCORE_RELEASE_ROOT:?SOFASCORE_RELEASE_ROOT не задан в env-файле}
sofascore_deploy_lock_init
[ "$SOFASCORE_DEPLOY_LOCK" = "$LOCK_PATH_BEFORE" ] || {
  log "ПУТЬ ЗАМКА ВЫКАТА ИЗМЕНИЛСЯ ПОСЛЕ ПЕРЕЧИТЫВАНИЯ env ($LOCK_PATH_BEFORE -> $SOFASCORE_DEPLOY_LOCK) — держу не тот замок"
  lock_alert "путь замка выката изменился под замком"
  exit 1
}

# ---- 0г. Недоставленные алерты ------------------------------------------------------------
# ДО выключателя: заглушенный автомат тем более обязан договорить то, что не смог сказать.
flush_pending

# ---- 0г2. Просроченные окна ----------------------------------------------------------------
# До выключателя (план 1245 §3.3, порядок тика): при .off разрешены только записи исходов и
# диагностика. Контур здесь не трогается.
close_overdue_windows
# Открытая запись, пережившая просроченное закрытие, — продолжение попытки (самоустановка
# автомата, сбой заморозки): исходы этого тика пишутся в неё.
WIN=$(latest_open_window)

# ---- 0д. Выключатель ----------------------------------------------------------------------
if is_plain "$OFF"; then
  if is_plain "$INFLIGHT" && ! said_today "$STATE/sofascore-off-reminded-$TODAY"; then
    tg_durable "🆘 SofaScore: автомат заглушен ($OFF), а незакрытая доставка ещё висит ($INFLIGHT). Бой: $LIVE_ROOT. НУЖНЫ РУКИ."
    mark_said "$STATE/sofascore-off-reminded-$TODAY"
  fi
  exit 0
fi

# ---- 0е. Предпосылки, без которых доставка сломала бы бой ---------------------------------
# Без общего .env платформы `docker compose` упал бы уже ПОСЛЕ перепина env-файла контура.
if [ ! -r "$PLATFORM_ENV" ]; then
  log "НЕТ ОБЩЕГО .env ПЛАТФОРМЫ ($PLATFORM_ENV) — доставка сломала бы контур на середине"
  set_off
  hands_close "" "нет общего .env платформы ($PLATFORM_ENV)" t
  tg_durable "🆘 SofaScore: общий .env платформы ($PLATFORM_ENV) недоступен — compose упал бы уже после перепина env-файла контура. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi

# ---- 1. Разбор прерванной доставки --------------------------------------------------------
# Маркер остаётся, только если прошлый запуск умер между началом доставки и её закрытием
# (в том числе перезагрузкой машины). Сначала ФАКТ, потом действие.
if is_plain "$INFLIGHT"; then
  OLD=$(snap_get OLD_RELEASE_ROOT)
  NEW=$(snap_get NEW_RELEASE_ROOT)
  # Разбор относится к ИСХОДНОМУ окну (оно в снимке), а не к сегодняшнему: обрыв ночью
  # разбирается и на следующие сутки. Снимок без WINDOW_ID (старый) — писать некуда.
  WIN_INFL=$(snap_get WINDOW_ID)
  infl_close(){ [ -n "$WIN_INFL" ] || return 0; window_close "$WIN_INFL" "$1" "$2" "$3" force; }
  # Неполный снимок опаснее отсутствующего: пустые пины артефакта прошли бы сверку как
  # «восстановленные», и откат поднял бы старые контейнеры с пустым бюджетом.
  if ! snapshot_ok; then
    log "НЕЗАКРЫТАЯ ДОСТАВКА, а снимок отката ($SNAPSHOT) пуст, неполон или нечитаем — не трогаю ничего"
    infl_close needs-hands "незакрытая доставка, снимок отката негоден" f
    set_off
    tg_durable "🆘 SofaScore: прошлая доставка оборвалась, но снимок отката ($SNAPSHOT) пуст, неполон или нечитаем — куда и с каким пином бюджета возвращать бой, неизвестно. Ничего не трогаю. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    exit 1
  fi
  # Закрытая delivered при живом INFLIGHT — нарушение инварианта: delivered пишется только
  # после снятия маркера. Верить ни записи, ни маркеру нельзя.
  if [ -n "$WIN_INFL" ] && [ "$(win_get "$WIN_INFL" OUTCOME)" = delivered ]; then
    log "НЕЗАКРЫТАЯ ДОСТАВКА при записи окна $WIN_INFL = delivered — нарушение инварианта, глушу автомат"
    infl_close unknown "маркер незакрытой доставки при записи delivered — нарушение инварианта" f
    set_off
    tg_durable "🆘 SofaScore: маркер незакрытой доставки ($INFLIGHT) висит, а запись окна $WIN_INFL уже говорит delivered — так быть не должно. Запись переписана в unknown, контур не трогал. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    exit 1
  fi
  RESTORE_PENDING=1
  on_old=$(mounts_all_in "$OLD")
  if [ "$on_old" = X ]; then
    log "НЕЗАКРЫТАЯ ДОСТАВКА, но docker не отвечает — понять, где стоит бой, нечем"
    tg_durable "⚠️ SofaScore: прошлая доставка оборвалась, а docker не отвечает — понять, с какого дерева смонтированы контейнеры, нечем. Ничего не трогаю, повторю следующим заходом. Лог: $LOG"
    exit 1
  fi
  if [ "$on_old" = 1 ]; then
    # Контейнеры не пересоздавали — но deploy.sh перепинивает env ДО них, и обрыв ровно в
    # этой щели оставляет env на новом дереве при контейнерах на старом. Не вернуть три
    # строки — значит оставить контур смешанным навсегда: следующий тик увидел бы
    # HEAD($SOFASCORE_RELEASE_ROOT) == master, записал бы маркер приёмки без единой
    # проверки и молча выходил бы нулём каждые пять минут.
    if ! repin_env_to_old "$OLD"; then
      infl_close needs-hands "обрыв до пересоздания контейнеров, env не вернулся к снимку" f
      set_off
      tg_durable "🆘 SofaScore: прошлая доставка оборвалась до пересоздания контейнеров (бой на $OLD), но вернуть env-файл к снимку не удалось — контур остался бы смешанным: файл говорит одно, контейнеры смонтированы с другого дерева. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
      exit 1
    fi
    # Паузы и слоты возвращаем ЗДЕСЬ, а не EXIT-trap'ом: иначе сообщение об исходе уходило
    # бы раньше восстановления, и оставшийся осушённым пул (или запаузенная история) не
    # попал бы ни в один алерт — автомат отчитался бы «⚠️ ничего страшного» о ночи, в
    # которой кампания не работает.
    restored_old=0
    restore_state && restored_old=1
    # Разбор завершён (контейнеры трогать не пришлось) — обслуживание возвращается.
    # Отказ здесь — такой же «контур не вернулся», как незавершённый restore_state:
    # обслуживание осталось бы под паузой навсегда, а автомат отчитался бы об успехе
    # и снял INFLIGHT (Sol круг 1).
    restore_maint || restored_old=0
    if [ "$restored_old" = 1 ]; then
      log "НЕЗАКРЫТАЯ ДОСТАВКА, но бой целиком на $OLD — контейнеры не трогаю, env возвращён к снимку"
      infl_close failed "доставка оборвалась до пересоздания контейнеров, бой остался на $OLD" t
      why=$(streak_tail)
      tg_durable "⚠️ SofaScore: прошлая доставка оборвалась на середине, но бой целиком остался на прежнем дереве ($OLD) — контейнеры не трогал, env-файл, паузы и пулы вернул к снимку.$why Следующая попытка — с новым коммитом master. Лог: $LOG"
      rm -f "$INFLIGHT"
    else
      log "НЕЗАКРЫТАЯ ДОСТАВКА: бой на $OLD, но контур не вернулся в работу:$RESTORE_NOTE"
      infl_close needs-hands "обрыв до пересоздания контейнеров, контур не вернулся:$RESTORE_NOTE" f
      tg_durable "🆘 SofaScore: прошлая доставка оборвалась (бой остался на $OLD, env вернул к снимку), но контур не вернулся в рабочее состояние —$RESTORE_NOTE Кампания будет стоять, пока это не поправят. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
      rm -f "$INFLIGHT"
      set_off
    fi
    exit 1
  fi
  log "НЕЗАКРЫТАЯ ДОСТАВКА и бой не на $OLD — откатываю комплектом"
  started_before=$(inspect -f '{{.State.StartedAt}}' "$SCHED")
  if rollback_to_old "$OLD" "$started_before"; then
    # Маркер снимаем в любом случае: откат подтверждён, бой на старом дереве, разбирать
    # «прерванную доставку» следующему тику незачем.
    rm -f "$INFLIGHT"
    if [ -n "$RESTORE_NOTE" ]; then
      log "ОТКАТ ПОДТВЕРЖДЁН, НО КОНТУР НЕ ВЕРНУЛСЯ В РАБОТУ:$RESTORE_NOTE — глушу автомат"
      infl_close needs-hands "откат после обрыва подтверждён, контур не вернулся:$RESTORE_NOTE" f
      tg_durable "🆘 SofaScore: прошлая доставка оборвалась, откат на $OLD подтверждён, НО контур не вернулся в рабочее состояние —$RESTORE_NOTE${ROLLBACK_NOTE} Кампания будет стоять, пока это не поправят. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
      set_off
    else
      infl_close failed "откат после обрыва доставки подтверждён, бой на $OLD" t
      why=$(streak_tail)
      tg_durable "⛔ SofaScore: прошлая доставка оборвалась на середине. Откат на $OLD подтверждён (шесть DAG перечитаны, ошибок импорта нет, три шлюза healthy на старом дереве, сторожа на нём же).${ROLLBACK_NOTE}$why Следующая попытка — с новым коммитом master. Лог: $LOG"
    fi
  else
    infl_close needs-hands "обрыв доставки, откат на $OLD не подтверждён" f
    tg_durable "🆘 SofaScore: прошлая доставка оборвалась И откат на $OLD не подтверждён.${ROLLBACK_NOTE} НУЖНЫ РУКИ. Если шлюз не поднялся и после отката — смотреть формат $(dirname "$(snap_get OLD_ARTIFACT_HOST)")/../gateway-state*/sofascore_allocations.json: новый код мог переписать ledger так, что старый бинарь его не читает; процедурой это не лечится. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    set_off
  fi
  exit 1
fi

# ---- 2. Нужна ли доставка ------------------------------------------------------------------
# Идёт ПЕРЕД проверкой законности боя: если доставлять нечего, к бою не обращаемся вовсе.
# --no-optional-locks обязателен: обычный rev-parse пишет .git/index, а дерево read-only.
LIVE=$(git -C "$LIVE_ROOT" --no-optional-locks rev-parse HEAD 2>/dev/null)
WANT=$(timeout -k 5 60 git ls-remote "$SOURCE_REPO" refs/heads/master 2>/dev/null | cut -f1)
is_sha40(){ case "$1" in *[!0-9a-f]*) return 1 ;; esac; [ "${#1}" = 40 ]; }
if ! is_sha40 "$WANT"; then
  log "master недоступен (git ls-remote $SOURCE_REPO вернул '$WANT') — вслепую не переключаемся"
  window_touch '?' "master недоступен (git ls-remote вернул '$WANT')"
  # Молчаливый выход съедал бы ежесуточный сигнал: недоступный master держит бой на старом
  # коде ровно так же, как неудачная доставка, — отсчёт «бой не подтверждён на master» идёт.
  announce_behind "⚠️ SofaScore: бой не подтверждён на master больше суток, сейчас master недоступен (git ls-remote $SOURCE_REPO вернул '$WANT') — бой остаётся на ${LIVE:0:8}. Причина — в $LOG."
  exit 0
fi
if [ "$LIVE" = "$WANT" ]; then
  # Совпадение HEAD — ЕЩЁ НЕ «бой в порядке». deploy.sh (в том числе ручной, по слову
  # «выкатывай») перепинивает env-файл ДО пересоздания контейнеров, и обрыв ровно в этой
  # щели даёт env на новом дереве при контейнерах на старом: HEAD сходится, контур
  # смешанный. Раньше автомат в этом состоянии молча писал маркер приёмки и выходил нулём
  # каждые пять минут — навсегда.
  live_mounts=$(mounts_all_in "$LIVE_ROOT")
  if [ "$live_mounts" = X ]; then
    log "бой на master, но проверить монты нечем (docker не отвечает) — маркер приёмки не трогаю"
    window_touch '?' "бой на master, монты проверить нечем (docker не отвечает)"
    exit 0
  fi
  if [ "$live_mounts" != 1 ]; then
    log "КОНТУР СМЕШАННЫЙ: env-файл говорит $LIVE_ROOT (это master), а контейнеры смонтированы с другого дерева"
    window_touch '?' "контур смешанный: env на master, контейнеры на другом дереве"
    if ! said_today "$STATE/sofascore-mixed-contour-$TODAY"; then
      tg_durable "🆘 SofaScore: env-файл контура говорит $LIVE_ROOT (это master), но контейнеры смонтированы с ДРУГОГО дерева — контур смешанный. Похоже, выкат оборвался между перепином env и пересозданием контейнеров. Доставлять нечего, а чинить это автомат не берётся: пересоздание контейнеров без осушения оборвало бы идущие прогоны. НУЖНЫ РУКИ. Лог: $LOG"
      mark_said "$STATE/sofascore-mixed-contour-$TODAY"
    fi
    exit 1
  fi
  # Бой на master и целиком на одном дереве. Маркер приёмки — утверждение «принято», и по
  # одним монтам его выдавать нельзя: контракт из шести признаков ловит и сторожа на старом
  # дереве, и осушённый пул, и ошибку импорта. Полную проверку делаем ровно там, где маркер
  # ВЫДАЁТСЯ: в установившемся режиме (маркер уже равен master) она стоила бы полутора
  # десятков внешних вызовов каждые пять минут круглосуточно, а автомат не сторож кампании.
  if [ "$(head -c 64 "$ACCEPTED" 2>/dev/null | tr -d ' \n\r')" != "$WANT" ]; then
    started=$(inspect -f '{{.State.StartedAt}}' "$SCHED")
    seen=X
    [ -n "$started" ] && seen=$(acceptance_seen "$LIVE_ROOT" "$started")
    if [ "$seen" = X ]; then
      log "бой на master, но контракт приёмки проверить нечем — маркер приёмки не трогаю"
      window_touch '?' "бой на master, контракт приёмки проверить нечем"
      exit 0
    fi
    if [ "$seen" != 1 ]; then
      log "БОЙ НА MASTER, НО КОНТРАКТ ПРИЁМКИ НЕ СОШЁЛСЯ — маркер приёмки не выдаю"
      window_touch '?' "бой на master, контракт приёмки не сошёлся"
      if ! said_today "$STATE/sofascore-contract-failed-$TODAY"; then
        tg_durable "⚠️ SofaScore: бой стоит на master ($LIVE_ROOT), но контур не проходит контракт приёмки из шести признаков (шесть DAG перечитаны и без ошибок импорта, три шлюза healthy на 1 GiB в проекте sofascore-gw, монты scheduler'а и шлюзов в этом дереве, слоты пулов как ожидается, три сторожа на нём же). Маркер приёмки не выдаю, доставлять нечего. Разбор: $LOG"
        mark_said "$STATE/sofascore-contract-failed-$TODAY"
      fi
      exit 0
    fi
    printf '%s\n' "$WANT" > "$ACCEPTED" 2>/dev/null || log "маркер приёмки $ACCEPTED не записан"
  fi
  # Бой = master и принят: отставания нет. Серию провалов это не сбрасывает (no-target её
  # пропускает); открытая запись без начатой попытки закроется no-target по своему дедлайну.
  rm -f "$BEHIND" 2>/dev/null
  window_touch - "бой = master, доставлять нечего"
  exit 0
fi
# Цель есть: открытая запись узнаёт её до любых проверок законности боя. Запись с начатой
# попыткой другого sha — чужой след (обрыв после снятия маркера доставки): её закроет
# просроченное закрытие, исходы новой цели в неё не пишутся.
if [ -n "$WIN" ] && [ -n "$(win_get "$WIN" ATTEMPT_AT)" ] && [ "$(win_get "$WIN" TARGET)" != "$WANT" ]; then
  WIN=""
fi
window_touch "$WANT" ""
ATTEMPTED=$STATE/sofascore-auto-deliver-attempted-${WANT:0:12}
announce_behind "⚠️ SofaScore: бой стоит на ${LIVE:0:8}, а master ${WANT:0:8} — бой не на master больше суток. Причина — в $LOG (контур занят, мало запаса до прогонов или попытка этого sha уже была)."

# ---- 3. Законность боя ----------------------------------------------------------------------
# Спрашивается только когда доставка нужна: тогда мы собираемся ЗАПОМНИТЬ это дерево как
# цель отката, и оно обязано быть настоящим замороженным деревом, а не чем угодно.
case "$LIVE_ROOT" in
  "$RELEASES_DIR"/*) ;;
  *) log "БОЕВОЕ ДЕРЕВО $LIVE_ROOT ВНЕ КАТАЛОГА РЕЛИЗОВ $RELEASES_DIR — не доставляю"
     set_off
     hands_close "" "боевое дерево вне каталога релизов" t
     tg_durable "🆘 SofaScore: боевое дерево ($LIVE_ROOT) лежит вне каталога релизов ($RELEASES_DIR) — откатывать было бы некуда. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
     exit 1 ;;
esac
is_sha40 "$LIVE" || LIVE=""
DIRTY=$(git -C "$LIVE_ROOT" --no-optional-locks status --porcelain 2>/dev/null)
if [ -z "$LIVE" ] || [ -n "$DIRTY" ]; then
  log "БОЕВОЕ ДЕРЕВО НЕ В ЗАКОННОМ СОСТОЯНИИ (HEAD='$LIVE', правок: $(printf '%s' "$DIRTY" | grep -c . || true)) — не доставляю"
  set_off
  hands_close "" "боевое дерево не в законном состоянии (HEAD или правки)" t
  tg_durable "🆘 SofaScore: боевое дерево ($LIVE_ROOT) не в законном состоянии — HEAD='$LIVE', в дереве есть правки. Оно должно быть чистым замороженным клоном: иначе откат уничтожил бы чужую работу. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi

# ---- 4. Свободен ли контур и хватит ли запаса до ближайшего прогона (#1980) -------------------
# Часов нет: попытка — когда контур свободен и до ближайшего запуска сбора по расписанию
# хватает на осушение, выкат и приёмку. Попытка этого sha уже была — молчим до нового коммита.
if odd_path "$ATTEMPTED"; then
  log "НА МЕСТЕ $ATTEMPTED НЕ ОБЫЧНЫЙ ФАЙЛ — состояние автомата недостоверно, глушу"
  set_off
  hands_close "" "на месте защёлки не обычный файл" t
  tg_durable "🆘 SofaScore: на месте защёлки $ATTEMPTED не обычный файл — понять, была ли попытка, нельзя. Ничего не делаю. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi
if is_plain "$ATTEMPTED"; then
  # rc=3/4 оставляют защёлку с пометкой busy: повтор того же sha — только после BUSY_RETRY.
  read -r mark since < "$ATTEMPTED" || true
  if [ "${mark:-}" = busy ] && [ "${since:-x}" -eq "${since:-x}" ] 2>/dev/null \
     && [ $(( $(date -u +%s) - since )) -ge "$BUSY_RETRY" ]; then
    rm -f "$ATTEMPTED"
  else
    exit 0
  fi
fi

if ! set_deadline; then
  log "метабаза не ответила про ближайший запуск сбора (или он не вычислен: DAG пропал, идёт прогон) — тик пропущен"
  window_note "метабаза не ответила про ближайший запуск сбора"
  exit 0
fi
IDLE_WAIT=$(( deadline - now - DEPLOY_CEILING - ACCEPT_WAIT ))
if [ "$IDLE_WAIT" -lt "$MIN_DRAIN" ]; then
  log "мало запаса: до ближайшего запуска сбора $(( (deadline - now) / 60 )) мин, на осушение осталось бы $IDLE_WAIT с (< $MIN_DRAIN) — доставка после прогона"
  window_note "мало запаса до ближайшего запуска сбора: $IDLE_WAIT с на осушение"
  exit 0
fi
DELIVER_TIMEOUT=$(( IDLE_WAIT + DEPLOY_CEILING ))
busy=$(contour_busy)
if [ "$busy" != 0 ]; then
  log "контур занят (dag_run в работе: '$busy'; X = метабаза недоступна) — тик пропущен"
  window_note "контур занят (dag_run в работе: '$busy')"
  exit 0
fi

# ---- 4а. Единый гейт Safe Auto-Deliver + GitHub CI (deploy/shared/auto_deliver_contract.md) -----
SAFE_GUARD=""
for cand in "${SAFE_AUTO_DELIVER_GUARD:-}" \
            "$HERE/../shared/safe_auto_deliver_guard.py" \
            "$HERE/dpf_safe_auto_deliver_guard.py" \
            "/usr/local/libexec/dpf-safe-auto-deliver-guard"; do
  if [ -n "$cand" ] && [ -f "$cand" ] && [ ! -L "$cand" ]; then
    SAFE_GUARD="$cand"
    break
  fi
done
if [ -z "$SAFE_GUARD" ]; then
  log "НЕ НАЙДЕН safe_auto_deliver_guard.py — fail-closed удержание ${WANT:0:8}"
  window_touch - "не найден safe_auto_deliver_guard.py"
  if ! said_today "$STATE/sofascore-guard-missing-$TODAY"; then
    tg_durable "⛔ SofaScore: не найден safe_auto_deliver_guard.py рядом с $SELF — автодоставка ${WANT:0:8} удержана fail-closed. Лог: $LOG"
    mark_said "$STATE/sofascore-guard-missing-$TODAY"
  fi
  exit 0
fi
GUARD_OUT=""
grc=2
if [ -d "$SOURCE_REPO" ] && git -C "$SOURCE_REPO" --no-optional-locks cat-file -e "$LIVE^{commit}" 2>/dev/null; then
  GUARD_OUT=$(python3 "$SAFE_GUARD" --source sofascore --repo "$SOURCE_REPO" --prod-sha "$LIVE" --target-sha "$WANT" --state-dir "$STATE" --check-ci 2>&1)
  grc=$?
else
  GH_SLUG_ARGS=()
  case "$SOURCE_REPO" in *github.com*) GH_SLUG_ARGS=(--github-repo "$SOURCE_REPO") ;; esac
  GUARD_OUT=$(python3 "$SAFE_GUARD" --source sofascore "${GH_SLUG_ARGS[@]}" --repo "$LIVE_ROOT" --prod-sha "$LIVE" --target-sha "$WANT" --state-dir "$STATE" --read-only-state --only-ci 2>&1)
  grc=$?
  if [ "$grc" = 0 ]; then
    tmp_guard=$(mktemp -d "${TMPDIR:-/tmp}/sofascore-guard.XXXXXX" 2>/dev/null) || tmp_guard=""
    if [ -n "$tmp_guard" ] \
       && git init --bare -q "$tmp_guard" 2>/dev/null \
       && { [ ! -d "$LIVE_ROOT/.git/objects" ] || printf '%s\n' "$LIVE_ROOT/.git/objects" > "$tmp_guard/objects/info/alternates"; } \
       && printf '%s\n' "$LIVE" > "$tmp_guard/refs/heads/live" \
       && timeout -k 5 60 git -C "$tmp_guard" fetch -q --no-tags "$SOURCE_REPO" "$WANT" 2>/dev/null; then
      GUARD_OUT=$(python3 "$SAFE_GUARD" --source sofascore --repo "$tmp_guard" "${GH_SLUG_ARGS[@]}" --prod-sha "$LIVE" --target-sha "$WANT" --state-dir "$STATE" 2>&1)
      grc=$?
    else
      GUARD_OUT="не удалось получить diff $LIVE..$WANT из $SOURCE_REPO"
      grc=2
    fi
    [ -n "$tmp_guard" ] && rm -rf "$tmp_guard"
  fi
fi
if [ "$grc" != 0 ]; then
  guard_flat=$(printf '%s' "$GUARD_OUT" | tr '\n' ' ')
  if [ "$grc" = 10 ]; then
    log "Safe Auto-Deliver удержал ${WANT:0:8} (NEEDS_OWNER): $guard_flat"
    window_touch - "NEEDS_OWNER (${WANT:0:8})"
    said_guard="$STATE/sofascore-needs-owner-said-${WANT:0:12}"
    if ! odd_path "$said_guard" && ! is_plain "$said_guard"; then
      tg_durable "⏸ SofaScore: коммит ${WANT:0:8} требует решения владельца (NEEDS_OWNER): $guard_flat. Автодоставка на паузе (для явного допуска создайте $STATE/sofascore-owner-approved-$WANT). Лог: $LOG"
      mk_marker "$said_guard" || true
    fi
    exit 0
  fi
  if [ "$grc" = 11 ]; then
    log "GitHub CI для ${WANT:0:8} ещё выполняется (CI_PENDING): $guard_flat — повтор следующим тиком"
    window_touch - "ожидание GitHub CI (${WANT:0:8})"
    exit 0
  fi
  log "GitHub CI / Safe Auto-Deliver не пропустил ${WANT:0:8} (код $grc): $guard_flat"
  window_touch - "GitHub CI/guard не пройден (${WANT:0:8}, код $grc)"
  said_guard="$STATE/sofascore-ci-blocked-said-${WANT:0:12}-$grc"
  if ! odd_path "$said_guard" && ! is_plain "$said_guard"; then
    tg_durable "⛔ SofaScore: коммит ${WANT:0:8} не прошёл проверку GitHub CI / Safe Auto-Deliver (код $grc): $guard_flat. Доставки не будет. Лог: $LOG"
    mk_marker "$said_guard" || true
  fi
  exit 0
fi
log "контур свободен, до ближайшего запуска сбора $(( (deadline - now) / 60 )) мин, запас на осушение ${IDLE_WAIT}s — начинаю попытку ${WANT:0:8}"
# Попытка начинается: открытая запись (продолжение) или новая.
if [ -z "$WIN" ] && ! window_open "$WANT"; then
  log "запись попытки не создаётся — доставку не начинаю"
  set_off
  tg_durable "🆘 SofaScore: не могу создать запись попытки в $STATE — исход доставки ${WANT:0:8} не попал бы в утреннюю сводку. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi

# ---- 5. Заморозка нового дерева ------------------------------------------------------------------
# Бой она не меняет: при любой неудаче защёлка не тратится и INFLIGHT не создаётся.
# Путь берётся из ВЫВОДА заморозки, а не вычисляется из sha: freeze_release.sh:41 берёт
# `git rev-parse --short=8` — «минимум 8, больше при коллизии».
NEW="$RELEASES_DIR/release-${WANT:0:8}"
if [ -d "$NEW" ]; then
  # Каталог от прошлой ночи может быть БИТЫМ: mv идёт до chmod 755 и до mkdir logs, а
  # airflow.compose.yaml монтирует ${ROOT}/logs с create_host_path: false. Пересоздать
  # его нельзя — freeze_release.sh:43 откажется, поэтому переиспользуем только целый.
  ok=1
  [ -d "$NEW/logs" ] || ok=0
  [ "$(stat -c %a "$NEW" 2>/dev/null)" = 755 ] || ok=0
  [ "$(git -C "$NEW" --no-optional-locks rev-parse HEAD 2>/dev/null)" = "$WANT" ] || ok=0
  [ -z "$(git -C "$NEW" --no-optional-locks status --porcelain 2>/dev/null)" ] || ok=0
  if [ "$ok" != 1 ]; then
    log "КАТАЛОГ $NEW УЖЕ ЕСТЬ И БИТЫЙ (logs/, права 755, HEAD=$WANT, чистота) — пересоздать его freeze_release.sh не даст"
    note_and_tell "каталог релиза $NEW уже есть и битый" \
      "⚠️ SofaScore: каталог релиза $NEW уже существует и не годится (нет logs/, права не 755, HEAD не тот или дерево грязное). Пересоздать его freeze_release.sh откажется — убрать руками. Доставки ${WANT:0:8} не будет, пока каталог на месте. Лог: $LOG"
    exit 1
  fi
  log "переиспользую целый каталог $NEW от прошлой попытки"
else
  log "замораживаю $WANT"
  if ! out=$(timeout -k 30 900 "$LIVE_ROOT/deploy/sofascore/freeze_release.sh" "$WANT" 2>&1); then
    printf '%s\n' "$out" >> "$LOG"
    note_and_tell "заморозка дерева ${WANT:0:8} не удалась" \
      "⚠️ SofaScore: заморозка дерева $WANT не удалась — бой не тронут, повторю следующим свободным тиком. Лог: $LOG"
    exit 1
  fi
  printf '%s\n' "$out" >> "$LOG"
  NEW=${out##*дерево заморожено: }
  NEW=${NEW%% (sha *}
  if [ ! -d "$NEW" ]; then
    note_and_tell "заморозка отчиталась несуществующим деревом" \
      "⚠️ SofaScore: заморозка отчиталась деревом '$NEW', которого нет. Бой не тронут, повторю следующим свободным тиком. Лог: $LOG"
    exit 1
  fi
fi

# Дедлайн держится по ЧАСАМ, а не по началу тика: заморозка дерева занимает до 900 с, и
# старт уезжал бы за ближайший запуск сбора. Пересчитываем ЗДЕСЬ, до снимка: дальше стоит
# RESTORE_PENDING=1, и выход прошёл бы через trap restore_state, чья неудача осталась бы немой.
IDLE_WAIT=$(( deadline - $(date -u +%s) - DEPLOY_CEILING - ACCEPT_WAIT ))
if [ "$IDLE_WAIT" -lt "$MIN_DRAIN" ]; then
  log "после заморозки запаса нет ($IDLE_WAIT с до дедлайна за вычетом потолков) — доставка после прогона"
  # Бой не тронут, защёлки нет: следующий свободный час доставит из этого же дерева. Это не
  # провал кода — исход busy в серию провалов не идёт.
  window_close "$WIN" busy "после заморозки запаса нет: $IDLE_WAIT с" t
  exit 0
fi
DELIVER_TIMEOUT=$(( IDLE_WAIT + DEPLOY_CEILING ))

# ---- 5а. Автомат = артефакт релиза (#1362) ---------------------------------------------------
# До снимка: при расхождении тик выходит, а контур не тронут.
ensure_automat_matches_release "$NEW"

# ---- 6. Снимок боя ---------------------------------------------------------------------------
OLD="$LIVE_ROOT"
SCHED_CREATED_BEFORE=$(inspect -f '{{.Created}}' "$SCHED")
if [ -z "$SCHED_CREATED_BEFORE" ]; then
  log "не читается .Created контейнера $SCHED — приёмке не на что опереться, доставки не будет"
  window_note "не читается .Created контейнера $SCHED"
  tg_durable "⚠️ SofaScore: не читается .Created контейнера $SCHED — приёмке не на что опереться (факт пересоздания недоказуем). Бой не тронут. Лог: $LOG"
  exit 1
fi
if ! mk_marker "$SNAPSHOT"; then
  set_off
  hands_close "" "снимок отката не записывается" t
  tg_durable "🆘 SofaScore: не могу записать снимок отката ($SNAPSHOT) — без него откатывать некуда. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi
{
  printf 'OLD_RELEASE_ROOT=%s\n' "$OLD"
  printf 'NEW_RELEASE_ROOT=%s\n' "$NEW"
  printf 'OLD_ARTIFACT_HOST=%s\n' "${SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST:-}"
  printf 'OLD_ARTIFACT_ID=%s\n' "${SOFASCORE_PROXY_BUDGET_ARTIFACT_ID:-}"
  printf 'SNAPSHOT_VERSION=2\n'
  printf 'WINDOW_ID=%s\n' "$WIN"
  printf 'HIST_PAUSED=%s\n' "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$HIST';")"
  printf 'REFRESH_PAUSED=%s\n' "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$REFRESH';")"
  printf 'MAINT_PAUSED=%s\n' "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$MAINT';")"
  printf 'COMPACT_PAUSED=%s\n' "$(metadb "SELECT is_paused FROM dag WHERE dag_id='$COMPACT';")"
  for p in $POOLS; do printf 'POOL_%s=%s\n' "$p" "$(metadb "SELECT slots FROM slot_pool WHERE pool='$p';")"; done
  printf 'SCHED_CREATED=%s\n' "$SCHED_CREATED_BEFORE"
} >> "$SNAPSHOT" 2>/dev/null
snap_ok=1
snapshot_ok || snap_ok=0
[ "$(snap_get OLD_RELEASE_ROOT)" = "$OLD" ] || snap_ok=0
[ "$(snap_get NEW_RELEASE_ROOT)" = "$NEW" ] || snap_ok=0
if [ "$snap_ok" != 1 ]; then
  log "СНИМОК ОТКАТА НЕ ЧИТАЕТСЯ ОБРАТНО ИЛИ МЕТАБАЗА НЕ ОТВЕТИЛА — доставки не будет"
  set_off
  hands_close "" "снимок отката не читается обратно или метабаза не ответила" t
  tg_durable "🆘 SofaScore: снимок отката ($SNAPSHOT) не читается обратно или метабаза не ответила про паузы и пулы. Доставки не будет: откатывать было бы вслепую. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi
RESTORE_PENDING=1

# ---- 7. Доставка -----------------------------------------------------------------------------
if ! mk_marker "$ATTEMPTED"; then
  log "НЕ СМОГ создать защёлку попытки $ATTEMPTED — доставку не начинаю"
  set_off
  hands_close "" "защёлка попытки не создаётся" t
  tg_durable "🆘 SofaScore: не могу создать защёлку попытки ($ATTEMPTED) — без неё доставка повторялась бы каждые 5 минут. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi
if ! mk_marker "$INFLIGHT"; then
  log "НЕ СМОГ создать маркер доставки $INFLIGHT — доставку не начинаю"
  set_off
  hands_close "" "маркер доставки не создаётся" t
  tg_durable "🆘 SofaScore: не могу создать маркер доставки ($INFLIGHT) — смерть между выкатом и приёмкой стала бы неотличима от успеха. Доставки не будет. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  exit 1
fi
# Попытка начата: цель в записи зафиксирована и дальше не меняется; DEADLINE — дедлайн этой
# попытки (ближайший запуск сбора по расписанию или потолок DEADLINE_MAX).
win_write "$WIN" "TARGET=$WANT" "ATTEMPT_AT=$(date -u +%FT%TZ)" "DEADLINE=$deadline" || true
log "ПОПЫТКА $WIN: доставляю ${WANT:0:8} ($NEW), запас на осушение ${IDLE_WAIT}s, потолок доставки ${DELIVER_TIMEOUT}s"
tg "🚚 SofaScore: контур свободен, начинаю доставку ${WANT:0:8} (автомат, запас на осушение $(( IDLE_WAIT / 60 )) мин)"

# Группой процессов: timeout обязан доставать и потомков. `docker exec` шага
# scheduler-health своего таймаута не имеет и пережил бы родителя, пересоздавая
# контейнеры параллельно с откатом. Рецепт едет вместе с кодом — deploy.sh берётся из
# НОВОГО дерева, тот же принцип, что SCHED_COMPOSE="$RELEASE/…" внутри него.
# 9>&- : без этого потомок унаследовал бы дескриптор замка и держал его.
setsid env SOFASCORE_DEPLOY_IDLE_WAIT="$IDLE_WAIT" \
  SOFASCORE_DEPLOY_LOCK="$SOFASCORE_DEPLOY_LOCK" \
  SOFASCORE_DEPLOY_LOCK_FD=8 \
  SOFASCORE_DEPLOY_WINDOW_ID="$WIN" \
  timeout -k 30 "$DELIVER_TIMEOUT" "$NEW/deploy/sofascore/deploy.sh" "$NEW" "$OLD" >> "$LOG" 2>&1 9>&- &
dpid=$!
wait "$dpid"; rc=$?
if [ "$rc" = 124 ]; then
  log "ТАЙМАУТ доставки (${DELIVER_TIMEOUT}s) — добиваю группу процессов"
  kill -TERM -"$dpid" 2>/dev/null
  sleep 5
  kill -KILL -"$dpid" 2>/dev/null
fi
log "deploy.sh вернул $rc"

# rc=4 — «контур занят, выкат не начат»: бой не тронут, откатывать нечего. С #1980 это не
# провал кода, а «не сейчас»: запись закрывается busy (в серию провалов не идёт), защёлка этого
# sha помечается busy и снимается через BUSY_RETRY: каждый drain стопорит историю, поэтому
# повтор — не каждый свободный час, а не чаще раза в 6 ч. Контур не вернулся —
# авария: failed, защёлка остаётся, выключатель.
# rc=3 — «окно дейли» (#1999): deploy.sh отказывает ещё до замка и снимка пауз, бой не тронут
# так же, как при rc=4. Без этой ветки блок 10 «откатывал» нетронутый контур — пересоздание
# контейнеров обрывало идущий прогон, а запись failed шла в серию провалов.
if [ "$rc" = 3 ] || [ "$rc" = 4 ]; then
  if [ "$rc" = 3 ]; then why="окно дейли 13:55–15:35 UTC"; else why="контур не освободился за ${IDLE_WAIT}s"; fi
  log "$why — выкат не начинался, откатывать нечего"
  # Возврат контура проверяем ЗДЕСЬ, а не оставляем EXIT-trap'у: deploy.sh на этом коде уже
  # вернул пул и паузы сам, но если не вернул — при `exit 0` неудача restore_state ушла бы в
  # один лог, а наружу пошло бы ⚠️ «ничего страшного» о ночи, в которую кампания стоит.
  restored=1
  restore_state || restored=0
  restore_maint || restored=0
  rm -f "$INFLIGHT"
  if [ "$restored" = 1 ]; then
    window_close "$WIN" busy "$why (deploy.sh rc=$rc), бой не тронут" t
    # Атомарно: пустая защёлка после обрыва записи заперла бы этот sha навсегда.
    if ! { printf 'busy %s\n' "$(date -u +%s)" > "$ATTEMPTED.tmp" && mv -f "$ATTEMPTED.tmp" "$ATTEMPTED"; } 2>/dev/null; then
      log "не смог пометить защёлку $ATTEMPTED как busy — снимаю её, повтор со следующего свободного часа"
      rm -f "$ATTEMPTED" "$ATTEMPTED.tmp"
    fi
  else
    window_close "$WIN" failed "$why (deploy.sh rc=$rc), бой не тронут, контур не вернулся" f
  fi
  if [ "$restored" != 1 ]; then
    log "ВЫКАТ НЕ НАЧАЛСЯ, И КОНТУР НЕ ВЕРНУЛСЯ В РАБОТУ:$RESTORE_NOTE — глушу автомат"
    set_off
    tg_durable "🆘 SofaScore: доставка ${WANT:0:8} не состоялась ($why, бой не тронут), И контур не вернулся в рабочее состояние —$RESTORE_NOTE Кампания будет стоять, пока это не поправят. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    exit 1
  fi
  tg_durable "⚠️ SofaScore: доставка ${WANT:0:8} не состоялась — $why (выкат не начинался, бой не тронут). Повторю не раньше чем через $(( BUSY_RETRY / 3600 )) ч, когда контур освободится. Лог: $LOG"
  exit 0
fi

# ---- 8. Приёмка ------------------------------------------------------------------------------
# Привязка — к ФАКТУ пересоздания контейнера, а не к часам автомата.
# Потолок ожидания держится по ЧАСАМ, а не по сумме sleep: один заход приёмки — это
# десяток внешних вызовов с таймаутами 20–30 с каждый, и «минус ACCEPT_POLL за виток»
# на деградировавшем docker/systemd вынес бы автомат далеко за конец окна, а в
# воскресенье — за 05:00, прямо на обслуживание манифеста. Витки тоже ограничены:
# остановившиеся часы иначе сделали бы цикл вечным.
accept_deadline=$(( $(date -u +%s) + ACCEPT_WAIT ))
accept_tries=$(( ACCEPT_WAIT / ACCEPT_POLL + 1 ))
seen=0
while [ "$rc" = 0 ]; do
  created=$(inspect -f '{{.Created}}' "$SCHED")
  if [ -n "$created" ] && [ "$created" != "$SCHED_CREATED_BEFORE" ]; then
    started=$(inspect -f '{{.State.StartedAt}}' "$SCHED")
    [ -n "$started" ] && seen=$(acceptance_seen "$NEW" "$started")
  fi
  [ "$seen" = 1 ] && break
  accept_tries=$(( accept_tries - 1 ))
  [ "$accept_tries" -le 0 ] && break
  [ "$(date -u +%s)" -ge "$accept_deadline" ] && break
  log "приёмки пока нет (ответ '$seen'), жду ещё ${ACCEPT_POLL}s"
  sleep "$ACCEPT_POLL"
  # Ещё раз ПОСЛЕ сна: перешагнув потолок во сне, цикл начал бы новый заход приёмки.
  [ "$(date -u +%s)" -ge "$accept_deadline" ] && break
done

if [ "$rc" = 0 ] && [ "$seen" = 1 ]; then
  # ---- 9. Успех --------------------------------------------------------------------------
  restored=1
  restore_state || restored=0
  restore_maint || restored=0
  printf '%s\n' "$WANT" > "$ACCEPTED" 2>/dev/null || log "маркер приёмки $ACCEPTED не записан"
  # Код в бою и принят — но если контур не вернулся в рабочее состояние (история осталась
  # на паузе, слот пула не восстановлен), это «зелёно, но пусто»: кампания простоит до
  # утра, ровно то, ради чего автомат и заведён. Такой исход обязан звучать как авария.
  if [ "$restored" != 1 ]; then
    log "ДОСТАВЛЕНО, НО КОНТУР НЕ ВЕРНУЛСЯ В РАБОТУ:$RESTORE_NOTE — глушу автомат"
    # Выключатель обязателен: контур стоит, и следующий коммит начал бы новый выкат прямо
    # на остановленной кампании. Разбирают руки, они же снимают .off.
    tg_durable "🆘 SofaScore: код ${WANT:0:8} доставлен и приёмка сошлась, НО контур не вернулся в рабочее состояние —$RESTORE_NOTE Кампания будет стоять, пока это не поправят. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    rm -f "$INFLIGHT"
    set_off
    window_close "$WIN" failed "доставлено и принято, но контур не вернулся:$RESTORE_NOTE" f
    exit 1
  fi
  # Доказательство учёта шага drain: оплаченный скоуп кампании либо доехал до state.json,
  # либо нет. На исход ночи оно не влияет (код в бою и принят), но должно звучать в отчёте:
  # без потребителя файл был бы мёртвым контрактом (Sol круг 1).
  accounted=$(read_drain_accounted)
  extra=""
  n=$( { ls -d "$RELEASES_DIR"/release-* 2>/dev/null || true; } | grep -c . )
  orphans=$( { ls -d "$RELEASES_DIR"/freeze.* 2>/dev/null || true; } | grep -c . )
  if [ "$n" -gt 5 ] || [ "$orphans" != 0 ]; then
    extra=" Пора убрать: деревьев release-* — $n, осиротевших freeze.* — $orphans."
  fi
  log "ДОСТАВЛЕНО: $NEW (sha ${WANT:0:8}), артефакт ${SOFASCORE_PROXY_BUDGET_ARTIFACT_ID:0:12}"
  # Маркер снимаем ПОСЛЕ гарантированной отправки: смерть между снятием и сообщением
  # оставила бы исход немым, а защёлка sha — следующие тики молчаливыми.
  tg_durable "✅ SofaScore: доставлено ${WANT:0:8} → $NEW, приёмка подтверждена (шесть DAG перечитаны после старта нового scheduler'а, ошибок импорта нет, три шлюза healthy на 1 GiB в проекте sofascore-gw, монты scheduler'а и шлюзов ведут в новое дерево, пулы как были, три сторожа на новом дереве). artifact_id=${SOFASCORE_PROXY_BUDGET_ARTIFACT_ID:0:12}, деплой занял $(( $(date -u +%s) - now ))s. Учёт оплаченного скоупа истории: $accounted.${extra}"
  # delivered пишется ПОСЛЕДНИМ (план 1245 §3.3): фаза finishing → снятие INFLIGHT → исход.
  # Обрыв до снятия маркера — следующий тик разберёт INFLIGHT (откат, failed); обрыв между
  # снятием и записью — просроченное закрытие даст unknown по DELIVERY_PHASE=finishing.
  win_write "$WIN" "DELIVERY_PHASE=finishing" || true
  rm -f "$INFLIGHT"
  window_close "$WIN" delivered "приёмка подтверждена" t
  exit 0
fi

# ---- 10. Провал: откат комплектом --------------------------------------------------------
log "ПРОВАЛ доставки (rc=$rc, приёмка '$seen') — откатываю бой на $OLD"
started_before=$(inspect -f '{{.State.StartedAt}}' "$SCHED")
# Запись — ДО отката, сообщение — после: откат рвать нельзя, а tg_durable умеет exit 1.
# RESTORED=f до подтверждения отката; подтверждённый чистый откат меняет только это поле.
# Запись не легла — считаем порог достигнутым (как раньше при незаписанном счётчике).
window_close "$WIN" failed "deploy.sh вернул $rc, приёмка '$seen' — откат на $OLD" f; wrc=$?
fails=$FAIL_NIGHTS_MAX
[ "$wrc" = 1 ] || fails=$(fail_streak)
if rollback_to_old "$OLD" "$started_before"; then
  log "ОТКАТ ПОДТВЕРЖДЁН: бой на $OLD"
  rm -f "$INFLIGHT"
  [ -n "$RESTORE_NOTE" ] || win_write "$WIN" "RESTORED=t" || true
  if [ -n "$RESTORE_NOTE" ]; then
    # Откат сошёлся, но кампания стоит — это не ⛔ «попробуем завтра», а авария: следующий
    # коммит начал бы новую доставку на остановленном контуре.
    log "ОТКАТ ПОДТВЕРЖДЁН, НО КОНТУР НЕ ВЕРНУЛСЯ В РАБОТУ:$RESTORE_NOTE — глушу автомат"
    tg_durable "🆘 SofaScore: доставка ${WANT:0:8} НЕ состоялась (deploy.sh вернул $rc, приёмка '$seen'), откат на $OLD подтверждён, НО контур не вернулся в рабочее состояние —$RESTORE_NOTE${ROLLBACK_NOTE} Кампания будет стоять, пока это не поправят. НУЖНЫ РУКИ. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
    set_off
  else
    msg="⛔ SofaScore: доставка ${WANT:0:8} НЕ состоялась (deploy.sh вернул $rc, приёмка '$seen'). Откат на $OLD подтверждён теми же шестью признаками.${ROLLBACK_NOTE} Провал $fails из $FAIL_NIGHTS_MAX подряд. Разбор: $LOG"
    if [ "$fails" -ge "$FAIL_NIGHTS_MAX" ]; then
      msg="$msg Больше не пробую — автомат заглушен, снять $OFF после разбора."
      set_off
    fi
    tg_durable "$msg"
  fi
else
  log "ОТКАТ НЕ ПОДТВЕРЖДЁН — глушу автомат, маркер доставки оставляю"
  tg_durable "🆘 SofaScore: доставка ${WANT:0:8} провалилась (rc=$rc) И откат на $OLD не подтверждён.${ROLLBACK_NOTE}${RESTORE_NOTE:+ Не вернулось:$RESTORE_NOTE} НУЖНЫ РУКИ. Если шлюз не поднялся и после отката — смотреть формат sofascore_allocations.json в каталогах состояния полос: новый код мог переписать ledger так, что старый бинарь его не читает, и процедурой отката это не лечится. Автомат глушу: снять $OFF после разбора. Лог: $LOG"
  set_off
fi
exit 1
