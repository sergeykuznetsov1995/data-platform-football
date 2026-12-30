#!/usr/bin/env bash
# Версионируемый ночной раннер обслуживания Iceberg (Этап 2 ревью инфраструктуры, 30.12.2026).
# Заменяет устаревшую привязку к .local/tasks/1892/night_runner.sh и .local/worktrees/night-runner.
# Работает от чистого origin/master в $REPO и хранит состояние/логи в /var/lib/dpf/watchdog/.
#
# Использование (cron или вручную):
#   RUN_BRONZE=1 SKIP_OPS=1 WAIT_FOR_MAINTENANCE_DAG=1 BRONZE_ONLY_TABLES="..." /root/watchdog/night_runner.sh
#   DRY=1 RUN_BRONZE=1 /root/watchdog/night_runner.sh
set -uo pipefail

REPO="${NIGHT_RUNNER_REPO:-/root/data-platform-football}"
ENV_FILE="${NIGHT_RUNNER_ENV_FILE:-$REPO/.env}"
STATE_DIR="${NIGHT_RUNNER_STATE_DIR:-/var/lib/dpf/watchdog/night-runner}"
LOG="${NIGHT_RUNNER_LOG:-/var/lib/dpf/watchdog/night_runner.log}"
PY="${NIGHT_RUNNER_PYTHON:-/root/.venvs/dpf-test/bin/python}"

mkdir -p "$STATE_DIR" "$(dirname "$LOG")"
exec > >(tee -a "$LOG") 2>&1

now() { TZ=Europe/Moscow date '+%F %T МСК'; }

TARGET="${TARGET_EPOCH:-0}"
echo "== $(now) armed; target $(TZ=Europe/Moscow date -d "@$TARGET" '+%F %T МСК')"
while [ "$(date +%s)" -lt "$TARGET" ]; do sleep 30; done
echo "== $(now) go"

[ -f "$REPO/scripts/maintain_ops.py" ] || { echo "ABORT: $REPO has no scripts/maintain_ops.py"; exit 2; }
[ -f "$ENV_FILE" ] || { echo "ABORT: env file not found: $ENV_FILE"; exit 2; }
echo "code: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)"

# Читаем только нужные переменные без печати их значений в лог.
set -a
TRINO_USER=$(grep -m1 -E '^TRINO_USER=' "$ENV_FILE" | cut -d= -f2- | tr -d '"'"'"' ')
TRINO_PASSWORD=$(grep -m1 -E '^TRINO_PASSWORD=' "$ENV_FILE" | cut -d= -f2- | tr -d '"'"'"' ')
AFPW=$(grep -m1 -E '^AIRFLOW_DB_PASSWORD=' "$ENV_FILE" | cut -d= -f2- | tr -d '"'"'"' ')
FBREF_CONTROL_DB_URI="postgresql://airflow:${AFPW}@127.0.0.1:5432/airflow"
set +a

APPLY=--apply
[ "${DRY:-0}" = 1 ] && APPLY=""

cd "$REPO" || exit 2

if [ "${SKIP_OPS:-0}" != 1 ]; then
  echo "-- ops maintenance dry-run $(now)"
  "$PY" scripts/maintain_ops.py --direct --journal "$STATE_DIR/ops-direct.jsonl" --stop-file "$STATE_DIR/ops-direct.stop" --seconds 300 ${OPS_ARGS:-}
  echo "ops dry rc=$?"
  if [ -n "$APPLY" ]; then
    echo "-- ops maintenance apply $(now)"
    "$PY" scripts/maintain_ops.py --direct --apply --journal "$STATE_DIR/ops-direct.jsonl" --stop-file "$STATE_DIR/ops-direct.stop" ${OPS_ARGS:-}
    echo "ops rc=$?  $(now)"
  fi
else
  echo "-- ops maintenance skipped (SKIP_OPS=1; handled by dag_iceberg_maintenance_daily) $(now)"
fi

if [ "${WAIT_FOR_MAINTENANCE_DAG:-0}" = 1 ] && [ "${RUN_BRONZE:-0}" = 1 ]; then
  _wait_i=0
  while [ "$_wait_i" -lt 60 ]; do
    _running=$(docker exec postgres psql -U airflow -d airflow -tAc "SELECT count(*) FROM dag_run WHERE dag_id='dag_iceberg_maintenance_daily' AND state='running';" 2>/dev/null | tr -d '[:space:]')
    [ "$_running" = "0" ] && break
    _wait_i=$((_wait_i + 1))
    echo "-- waiting for dag_iceberg_maintenance_daily (${_wait_i}/60, running=${_running:-err}) $(now)"
    sleep 30
  done
  _running=$(docker exec postgres psql -U airflow -d airflow -tAc "SELECT count(*) FROM dag_run WHERE dag_id='dag_iceberg_maintenance_daily' AND state='running';" 2>/dev/null | tr -d '[:space:]')
  if [ "$_running" != "0" ]; then
    echo "SKIP: dag_iceberg_maintenance_daily still running (running=${_running:-err}) $(now)"
    echo "== $(now) done"
    exit 0
  fi
fi

if [ "${RUN_BRONZE:-0}" = 1 ]; then
  if [ -n "${BRONZE_ONLY_TABLES:-}" ]; then
    TABLES=""
    for t in $BRONZE_ONLY_TABLES; do
      TABLES="$TABLES --table $t"
    done
  else
    TABLES=$("$PY" -c "import sys; sys.path[:0]=['dags','.']; from utils.bronze_compaction import BRONZE_COMPACTION_TABLES as T; print(' '.join('--table '+t for t in dict.fromkeys(T)))")
  fi
  echo "-- bronze compaction $(now) ($(echo "$TABLES" | wc -w | awk '{print $1/2}') tables)"
  "$PY" scripts/compact_bronze.py --direct $APPLY $TABLES --state-file "$STATE_DIR/apply-state.json" --journal "$STATE_DIR/apply-journal.jsonl" --stop-file "$STATE_DIR/stop" ${BRONZE_ARGS:-}
  echo "bronze rc=$?  $(now)"
fi

tail -1 "$STATE_DIR/ops-direct.jsonl" 2>/dev/null | cut -c1-400 || true
tail -1 "$STATE_DIR/apply-journal.jsonl" 2>/dev/null | cut -c1-400 || true
echo "== $(now) done"
