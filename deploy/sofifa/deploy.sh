#!/usr/bin/env bash
# Выкат замороженного дерева на изолированный контур SoFIFA v2 (проект sofifa-airflow,
# Epic #2868, Wave 3). Zero-Trino, Zero-Proxy.
# Использование: bash deploy/sofifa/deploy.sh <release-root>
#   Откат: запустить deploy.sh из СТАРОГО дерева с путём к этому старому дереву.
# Переменные — из $SOFIFA_ENV_FILE (по умолчанию /etc/data-platform/sofifa.env).
# Коды возврата:
#   2 — предпосылки;
#   4 — замок выката или dag_ingest_sofifa_v2 заняты (бой не тронут);
#   6 — запуск scheduler'а / DagBag / монты / проверка zero-proxy+zero-trino;
#   7 — восстановление паузы DAG.
set -euo pipefail

RELEASE="${1:?путь к замороженному дереву}"
ENV_FILE="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
# shellcheck source=deploy/sofifa/env.sh
. "$(dirname "$0")/env.sh"
sofifa_load_env "$ENV_FILE" || exit 2
: "${SOFIFA_RUNTIME_DIR:?}" "${SOFIFA_RELEASES_DIR:?}" "${SOFIFA_PLATFORM_ENV_FILE:?}"

LOG="$SOFIFA_RUNTIME_DIR/deploy.log"
SCHED_COMPOSE="$RELEASE/deploy/sofifa/airflow.compose.yaml"
SCHED=sofifa-airflow-scheduler
METADB=sofifa-airflow-metadb
DAG_ID=dag_ingest_sofifa_v2
POOL_NAME=ingest_scraper_pool
POOL_SLOTS="${SOFIFA_INGEST_POOL_SLOTS:-1}"
PSQL="timeout -k 5 ${SOFIFA_DEPLOY_METADB_TIMEOUT:-30} docker exec $METADB psql -U airflow -d airflow -At -c"

log() {
  local msg="[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] $*"
  if [ -d "$SOFIFA_RUNTIME_DIR" ]; then
    echo "$msg" | tee -a "$LOG"
  else
    echo "$msg"
  fi
}
is_paused() { $PSQL "SELECT coalesce((SELECT CASE WHEN is_paused THEN 't' ELSE 'f' END FROM dag WHERE dag_id='$DAG_ID'),'-');"; }
set_pool() {
  timeout -k 5 60 docker exec "$SCHED" airflow pools set "$POOL_NAME" "$POOL_SLOTS" 'Serialize SoFIFA v2 ingest runs (isolated sofifa-airflow contour)' >> "$LOG" 2>&1 8>&-
}
set_pause() {  # set_pause <t|f>
  local verb=pause
  [ "$1" = f ] && verb=unpause
  timeout -k 5 60 docker exec "$SCHED" airflow dags "$verb" "$DAG_ID" >> "$LOG" 2>&1 8>&- || true
  [ "$(is_paused)" = "$1" ] || { log "$DAG_ID не встал в paused=$1"; exit 7; }
}

STEP="start"
WAS_PAUSED=""
OLD_RELEASE_ROOT="${SOFIFA_RELEASE_ROOT:-}"
REPINNED=0
on_exit() {
  local rc=$?
  [ "$rc" -eq 0 ] && return 0
  set +e
  if [ "$REPINNED" = "1" ] && [ "$rc" -ne 7 ] && [ -n "$OLD_RELEASE_ROOT" ]; then
    if sofifa_set_env_var "$ENV_FILE" SOFIFA_RELEASE_ROOT "$OLD_RELEASE_ROOT"; then
      log "reverted SOFIFA_RELEASE_ROOT to $OLD_RELEASE_ROOT after failure at step '$STEP' (rollback container manually if started)"
    else
      log "MANUAL ACTION REQUIRED: failed to revert SOFIFA_RELEASE_ROOT to $OLD_RELEASE_ROOT in $ENV_FILE"
    fi
  fi
  log "FAILED at step '$STEP' (rc=$rc); env file: $ENV_FILE"
  if [ "$rc" -eq 4 ] && [ "$WAS_PAUSED" = f ]; then
    timeout -k 5 60 docker exec "$SCHED" airflow dags unpause "$DAG_ID" >> "$LOG" 2>&1 8>&-
    [ "$(is_paused)" = f ] && log "$DAG_ID unpaused back (nothing deployed)" \
      || log "MANUAL ACTION REQUIRED: $DAG_ID is still paused — unpause it by hand"
  fi
  exit "$rc"
}
trap on_exit EXIT

STEP="preflight"
[ -d "$SOFIFA_RUNTIME_DIR" ] || { echo "нет runtime-каталога $SOFIFA_RUNTIME_DIR" >&2; exit 2; }
case "$RELEASE" in
  "$SOFIFA_RELEASES_DIR"/release-*) ;;
  *) echo "дерево $RELEASE вне каталога релизов $SOFIFA_RELEASES_DIR" >&2; exit 2 ;;
esac
[ "$(readlink -f "$RELEASE")" = "$RELEASE" ] || { echo "путь дерева не канонический: $RELEASE" >&2; exit 2; }
[ -f "$SCHED_COMPOSE" ] && [ -f "$RELEASE/deploy/sofifa/.airflowignore" ] \
  || { echo "в $RELEASE нет deploy/sofifa/airflow.compose.yaml или .airflowignore" >&2; exit 2; }
for d in "$SOFIFA_RUNTIME_DIR/logs" "$SOFIFA_RUNTIME_DIR/raw" "$SOFIFA_RUNTIME_DIR/checkpoints"; do
  [ -d "$d" ] && [ ! -L "$d" ] || { echo "каталог состояния не на месте: $d" >&2; exit 2; }
done
[ -r "$SOFIFA_PLATFORM_ENV_FILE" ] || { echo "нет общего env-файла платформы: $SOFIFA_PLATFORM_ENV_FILE" >&2; exit 2; }

STEP="lock"
sofifa_deploy_lock_init || exit 2
if [ -n "${SOFIFA_DEPLOY_LOCK_FD:-}" ]; then
  [ "/proc/self/fd/$SOFIFA_DEPLOY_LOCK_FD" -ef "$SOFIFA_DEPLOY_LOCK" ] \
    || { echo "SOFIFA_DEPLOY_LOCK_FD ведёт не на $SOFIFA_DEPLOY_LOCK" >&2; exit 2; }
  flock -n "$SOFIFA_DEPLOY_LOCK_FD" || { echo "унаследованный замок выката занят" >&2; exit 4; }
else
  lock_rc=0
  sofifa_take_deploy_lock 8 || lock_rc=$?
  [ "$lock_rc" = 2 ] && exit 2
  if [ "$lock_rc" = 1 ]; then
    log "замок выката занят ($SOFIFA_DEPLOY_LOCK) — выкат не начат"
    exit 4
  fi
fi

STEP="idle"
running=$($PSQL "SELECT count(*) FROM dag_run WHERE dag_id='$DAG_ID' AND state IN ('running','queued');" || true)
[ -n "$running" ] || { log "метабаза $METADB не ответила про идущие прогоны — nothing deployed"; exit 4; }
[ "$running" = 0 ] || { log "идёт прогон $DAG_ID ($running running/queued) — nothing deployed"; exit 4; }

WAS_PAUSED=$(is_paused || true)
case "$WAS_PAUSED" in
  t|f)
    timeout -k 5 60 docker exec "$SCHED" airflow dags pause "$DAG_ID" >> "$LOG" 2>&1 8>&- || true
    [ "$(is_paused)" = t ] || { log "$DAG_ID не встал на паузу — nothing deployed"; exit 4; }
    busy=$($PSQL "SELECT (SELECT count(*) FROM dag_run WHERE dag_id='$DAG_ID' AND state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE dag_id='$DAG_ID' AND state IN ('queued','running','restarting'));" || true)
    [ "$busy" = 0 ] || { log "после паузы контур не пуст ('${busy:-нет ответа}') — nothing deployed"; exit 4; }
    ;;
  -)
    WAS_PAUSED=""
    log "$DAG_ID ещё не зарегистрирован (первый подъём) — паузить нечего"
    ;;
  *)
    WAS_PAUSED=""
    log "метабаза не ответила про паузу $DAG_ID — nothing deployed"
    exit 4
    ;;
esac
log "idle: $DAG_ID свободен; deploy $RELEASE"

STEP="repin-env"
sofifa_set_env_var "$ENV_FILE" SOFIFA_RELEASE_ROOT "$RELEASE"
REPINNED=1
sofifa_load_env "$ENV_FILE"
[ "$SOFIFA_RELEASE_ROOT" = "$RELEASE" ] || { log "env-файл не принял новый SOFIFA_RELEASE_ROOT"; exit 2; }
log "env-файл $ENV_FILE перепинован на $RELEASE"

STEP="scheduler-up"
SOFIFA_RELEASE_ROOT="$RELEASE" \
docker compose -p sofifa-airflow -f "$SCHED_COMPOSE" --project-directory "$RELEASE" \
  --env-file "$SOFIFA_PLATFORM_ENV_FILE" --env-file "$ENV_FILE" \
  up -d --no-deps --force-recreate airflow-scheduler >> "$LOG" 2>&1 8>&- || { log "scheduler up failed"; exit 6; }
STARTED=$(docker inspect -f '{{.State.StartedAt}}' "$SCHED")
log "scheduler up (StartedAt $STARTED)"

STEP="pools"
for _ in $(seq 1 30); do
  timeout -k 5 60 docker exec "$SCHED" airflow pools list >/dev/null 2>&1 8>&- && break
  sleep 5
done
set_pool
log "pool $POOL_NAME set to $POOL_SLOTS"

STEP="acceptance"
present=""; errs=""; active=""
for _ in $(seq 1 60); do
  errs=$($PSQL "SELECT count(*) FROM import_error;" || true)
  active=$($PSQL "SELECT count(*) FROM dag WHERE is_active;" || true)
  present=$($PSQL "SELECT count(*) FROM dag WHERE dag_id='$DAG_ID' AND is_active AND NOT has_import_errors AND last_parsed_time > TIMESTAMPTZ '$STARTED';" || true)
  [ "$present" = "1" ] && [ "$active" = "1" ] && [ "$errs" = "0" ] && break
  sleep 10
done
log "dags parsed=$present active=$active import_errors=$errs"
[ "$errs" = "0" ] || { log "import_error present ($errs)"; exit 6; }
[ "$active" = "1" ] && [ "$present" = "1" ] || { log "expected exactly 1 active parsed DAG ($DAG_ID), got active='$active' parsed='$present'"; exit 6; }

for _ in $(seq 1 30); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' "$SCHED" 2>/dev/null)" = "healthy" ] && break
  sleep 10
done
[ "$(docker inspect -f '{{.State.Health.Status}}' "$SCHED")" = "healthy" ] || { log "$SCHED unhealthy"; exit 6; }

got_mounts=$(sofifa_mounts_in "$SCHED" "$SOFIFA_RELEASES_DIR" "$RELEASE" 5 8>&-)
[ "$got_mounts" = "1" ] || { log "монты $SCHED ведут не в $RELEASE"; exit 6; }
clean_env=$(sofifa_clean_env_ok "$SCHED" 8>&-)
[ "$clean_env" = "1" ] || { log "$SCHED нарушает инвариант zero-proxy/zero-trino"; exit 6; }
log "mounts ok; zero-proxy/zero-trino env ok"

STEP="pauses"
# На первом подъёме DAG всегда остаётся на паузе до W3.2 canary и W4.1 расписания.
want="${WAS_PAUSED:-t}"
set_pause "$want"
log "DONE release=$RELEASE $DAG_ID paused=$want"
