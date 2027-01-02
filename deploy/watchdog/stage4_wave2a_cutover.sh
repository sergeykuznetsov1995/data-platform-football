#!/usr/bin/env bash
# Stage 4 Wave 2a cutover (#2882):
#   Phase A (--apply-archive): Archive inactive /root folders + upgrade watchdogs/backup/logrotate
#                              (zero impact on active WhoScored containers or acceptance!).
#   Phase B (--apply-whoscored / --cleanup-whoscored-legacy):
#                              Fail-closed WhoScored cutover to /opt/whoscored + /var/lib/dpf/whoscored
#                              + /usr/local/libexec/whoscored (refuses while whoscored-inflight exists
#                              or any dag_run is running/queued or next scheduled run is < 30 min).
# Modes:
#   --check                     Read-only inspection (default)
#   --apply-archive             Migrate 4 inactive /root folders + sync watchdogs/backup/logrotate
#   --apply-whoscored           Fail-closed cutover of WhoScored to /opt/whoscored + /var/lib/dpf/whoscored
#   --cleanup-whoscored-legacy  Fail-closed removal of /root/whoscored-1017-runtime and legacy copies
#   --rollback <BACKUP_DIR>     Restore backed-up crontab, watchdogs, logrotate, and legacy scripts
set -euo pipefail

MODE="${1:---check}"
ROLLBACK_DIR="${2:-}"

REPO="${REPO:-/root/data-platform-football}"
WATCHDOG_DIR="${WATCHDOG_DIR:-/root/watchdog}"
STATE_DIR="${STATE_DIR:-$WATCHDOG_DIR/state}"
LIBEXEC_DIR="${LIBEXEC_DIR:-/usr/local/libexec}"
VARLIB_DPF="${VARLIB_DPF:-/var/lib/dpf}"
WHOSCORED_CODE_DIR="${WHOSCORED_CODE_DIR:-/opt/whoscored}"
WHOSCORED_STATE_DIR="${WHOSCORED_STATE_DIR:-$VARLIB_DPF/whoscored}"
BACKUP_ROOT="${BACKUP_ROOT:-$VARLIB_DPF/watchdog/backups}"
LOGROTATE_FILE="${LOGROTATE_FILE:-/etc/logrotate.d/dpf-watchdog-varlib}"

LEGACY_A0="${LEGACY_A0:-/root/a0-window-2026-08-03}"
LEGACY_FBREF_BACKFILL="${LEGACY_FBREF_BACKFILL:-/root/fbref_history_backfill}"
LEGACY_WS_BACKFILL="${LEGACY_WS_BACKFILL:-/root/whoscored_history_backfill}"
LEGACY_SOCCERDATA="${LEGACY_SOCCERDATA:-/root/soccerdata}"

LEGACY_WS_RUNTIME="${LEGACY_WS_RUNTIME:-/root/whoscored-1017-runtime}"
LEGACY_WS_DELIVERIES="${LEGACY_WS_DELIVERIES:-/root/whoscored-deliveries}"
LEGACY_WS_SCRIPT="${LEGACY_WS_SCRIPT:-/root/whoscored-auto-deliver.sh}"
WS_PROXY_HOST_FILE="${WS_PROXY_HOST_FILE:-/etc/data-platform/platform-proxys.txt}"
LEGACY_SHARED_PROXY_FILE="${LEGACY_SHARED_PROXY_FILE:-/root/dpf-whoscored-merge/proxys.txt}"

NEW_FBREF_BACKFILL="$VARLIB_DPF/fbref/history-backfill"
NEW_WS_BACKFILL="$VARLIB_DPF/whoscored/history-backfill-legacy"
NEW_WS_OUT="$WHOSCORED_STATE_DIR/deliveries"
WS_SCHEDULER="${WS_SCHEDULER:-whoscored-airflow-scheduler}"
WS_METADB="${WS_METADB:-whoscored-airflow-metadb}"
WS_MIN_MARGIN="${WS_MIN_MARGIN:-1800}"
WS_DRAIN_WAIT="${WS_DRAIN_WAIT:-1200}"
WS_DRAIN_SLEEP="${WS_DRAIN_SLEEP:-15}"
WS_HEALTH_WAIT="${WS_HEALTH_WAIT:-120}"
WS_HEALTH_SLEEP="${WS_HEALTH_SLEEP:-5}"
WS_BG_UNIT="${WS_BG_UNIT:-dpf-wave2a-whoscored}"
WS_BG_LOG="${WS_BG_LOG:-$VARLIB_DPF/watchdog/stage4_wave2a_whoscored.log}"

OLD_CRON_WS="/root/whoscored-auto-deliver.sh"
NEW_CRON_WS="$LIBEXEC_DIR/whoscored/auto_deliver.sh"

atomic_install() {
  local src="$1" dst="$2" mode="$3"
  local tmp
  mkdir -p "$(dirname "$dst")"
  tmp="${dst}.tmp.$$"
  cp "$src" "$tmp"
  chmod "$mode" "$tmp"
  mv -f "$tmp" "$dst"
}

atomic_write() {
  local dst="$1" mode="$2"
  local tmp
  mkdir -p "$(dirname "$dst")"
  tmp="${dst}.tmp.$$"
  cat > "$tmp"
  chmod "$mode" "$tmp"
  mv -f "$tmp" "$dst"
}

render_logrotate() {
  cat <<'EOF'
/var/lib/dpf/watchdog/*.log
/var/lib/dpf/sofascore/pipeline-watchdog/watchdog.log
/var/lib/dpf/clubelo/deliveries/*.log
/var/lib/dpf/understat/deliveries/*.log
/var/lib/dpf/whoscored/deliveries/*.log
/var/lib/dpf/transfermarkt/deploy.log
/var/lib/dpf/transfermarkt/rotate_state.log
/var/lib/dpf/transfermarkt/auto-deliver/*.log
/var/lib/dpf/sofascore/all-men/deploy.log
/var/lib/dpf/sofascore/auto-deliver/*.log
/var/lib/dpf/fotmob/history-backfill/logs/*.log {
    daily
    rotate 7
    maxsize 50M
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
}
EOF
}

read_ws_mount() {
  local dest="$1"
  docker inspect "$WS_SCHEDULER" \
    --format "{{range .Mounts}}{{if eq .Destination \"$dest\"}}{{.Source}}{{end}}{{end}}" 2>/dev/null || true
}

rewrite_crontab() {
  sed -e "s#${OLD_CRON_WS}#${NEW_CRON_WS}#g"
}

check_mode() {
  echo "=== Stage 4 Wave 2a check (read-only) ==="
  echo "REPO=$REPO HEAD=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo missing)"
  echo "LEGACY_A0=$([ -d "$LEGACY_A0" ] && echo present || echo absent)"
  echo "LEGACY_FBREF_BACKFILL=$([ -d "$LEGACY_FBREF_BACKFILL" ] && echo present || echo absent)"
  echo "NEW_FBREF_BACKFILL=$([ -d "$NEW_FBREF_BACKFILL" ] && echo present || echo absent)"
  echo "LEGACY_WS_BACKFILL=$([ -d "$LEGACY_WS_BACKFILL" ] && echo present || echo absent)"
  echo "NEW_WS_BACKFILL=$([ -d "$NEW_WS_BACKFILL" ] && echo present || echo absent)"
  echo "LEGACY_SOCCERDATA=$([ -d "$LEGACY_SOCCERDATA" ] && echo present || echo absent)"
  echo "LOGROTATE_HAS_WHOSCORED=$(grep -qs "$NEW_WS_OUT" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "WHOSCORED_ACCEPTED=$(cat "$STATE_DIR/whoscored-accepted" 2>/dev/null || echo absent)"
  echo "WHOSCORED_INFLIGHT=$([ -e "$STATE_DIR/whoscored-inflight" ] && echo present || echo absent)"
  echo "WHOSCORED_OFF=$([ -e "$STATE_DIR/whoscored-auto-deliver.off" ] && echo present || echo absent)"
  echo "WHOSCORED_SRC_MOUNT=$(read_ws_mount /opt/whoscored-src)"
  echo "WHOSCORED_LOGS_MOUNT=$(read_ws_mount /opt/airflow/logs)"
  echo "WHOSCORED_PROXY_MOUNT=$(read_ws_mount /opt/airflow/proxys.txt)"
  echo "WS_PROXY_HOST_FILE=$([ -f "$WS_PROXY_HOST_FILE" ] && echo present || echo absent)"
  echo "OPT_WHOSCORED_CURRENT=$(readlink "$WHOSCORED_CODE_DIR/releases/current" 2>/dev/null || echo absent)"
  echo "LEGACY_WS_RUNTIME=$([ -d "$LEGACY_WS_RUNTIME" ] && echo present || echo absent)"
  echo "LEGACY_WS_DELIVERIES=$([ -d "$LEGACY_WS_DELIVERIES" ] && echo present || echo absent)"
  echo "NEW_WS_DELIVERIES=$([ -d "$NEW_WS_OUT" ] && echo present || echo absent)"
  echo "LIBEXEC_WS_AUTO=$([ -x "$NEW_CRON_WS" ] && echo installed || echo missing)"
  echo "LIBEXEC_WS_GUARD=$([ -x "$LIBEXEC_DIR/whoscored/safe_auto_deliver_guard.py" ] && echo installed || echo missing)"
  echo "CRONTAB_WS_LINES:"
  (crontab -l 2>/dev/null || true) | grep -E "whoscored-auto-deliver|libexec/whoscored/auto_deliver" || echo "  (none)"
  echo "CHECK_RESULT=OK"
}

apply_archive_mode() {
  local dirty ts bk
  dirty=$(git -C "$REPO" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: $REPO has tracked local modifications" >&2
    exit 1
  fi
  if pgrep -f 'fbref_history_backfil[l]/driver\.sh|whoscored_history_backfil[l]/driver\.sh' >/dev/null 2>&1; then
    echo "ERROR: refusing archive — legacy backfill driver is still running" >&2
    exit 1
  fi
  for rel in \
    deploy/watchdog/status_page.py \
    deploy/watchdog/empty_runs_watch.py \
    deploy/watchdog/hourly_state.py \
    deploy/watchdog/platform_backup.sh; do
    if [ ! -f "$REPO/$rel" ]; then
      echo "ERROR: missing required file $REPO/$rel" >&2
      exit 1
    fi
  done

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2a-archive-$ts"
  mkdir -p "$bk" "$NEW_FBREF_BACKFILL" "$NEW_WS_BACKFILL"
  echo "BACKUP_DIR=$bk"

  for f in status_page.py empty_runs_watch.py hourly_state.py platform_backup.sh; do
    [ -f "$WATCHDOG_DIR/$f" ] && cp -a "$WATCHDOG_DIR/$f" "$bk/$f.before"
  done
  [ -f "$LOGROTATE_FILE" ] && cp -a "$LOGROTATE_FILE" "$bk/dpf-watchdog-varlib.before"

  if [ -d "$LEGACY_FBREF_BACKFILL" ]; then
    cp -a --update=none "$LEGACY_FBREF_BACKFILL"/. "$NEW_FBREF_BACKFILL"/
    if [ -f "$LEGACY_FBREF_BACKFILL/status.md" ] && [ ! -s "$NEW_FBREF_BACKFILL/status.md" ]; then
      echo "ERROR: failed to verify $NEW_FBREF_BACKFILL/status.md" >&2
      exit 1
    fi
  fi
  if [ -d "$LEGACY_WS_BACKFILL" ]; then
    cp -a --update=none "$LEGACY_WS_BACKFILL"/. "$NEW_WS_BACKFILL"/
    if [ -f "$LEGACY_WS_BACKFILL/queue.txt" ] && [ ! -s "$NEW_WS_BACKFILL/queue.txt" ]; then
      echo "ERROR: failed to verify $NEW_WS_BACKFILL/queue.txt" >&2
      exit 1
    fi
  fi
  if [ -d "$LEGACY_A0" ]; then
    cp -a "$LEGACY_A0" "$bk/a0-window-2026-08-03"
  fi
  if [ -d "$LEGACY_SOCCERDATA" ]; then
    cp -a "$LEGACY_SOCCERDATA" "$bk/soccerdata"
  fi

  for f in status_page.py empty_runs_watch.py hourly_state.py platform_backup.sh; do
    atomic_install "$REPO/deploy/watchdog/$f" "$WATCHDOG_DIR/$f" 0755
  done
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644

  for path in "$LEGACY_A0" "$LEGACY_FBREF_BACKFILL" "$LEGACY_WS_BACKFILL" "$LEGACY_SOCCERDATA"; do
    if [ -d "$path" ]; then
      rm -rf "$path"
      echo "ARCHIVED_AND_REMOVED=$path"
    fi
  done
  echo "APPLY_ARCHIVE_RESULT=OK"
}

ws_sql() {
  timeout -k 5 30 docker exec "$WS_METADB" psql -U airflow -d airflow -At -c "$1"
}

ws_wait_healthy() {
  local deadline status pids
  deadline=$(( $(date -u +%s) + WS_HEALTH_WAIT ))
  while :; do
    status=$(docker inspect "$WS_SCHEDULER" --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' 2>/dev/null || true)
    pids=$(docker inspect "$WS_SCHEDULER" --format '{{.HostConfig.PidsLimit}}' 2>/dev/null || true)
    if [ "$status" = "healthy" ]; then
      if [ "$pids" != "4096" ]; then
        echo "ERROR: $WS_SCHEDULER healthy but PidsLimit=${pids:-none} (expected 4096)" >&2
        return 1
      fi
      echo "[$(date -u +%FT%TZ)] OK $WS_SCHEDULER health=$status pids=$pids"
      return 0
    fi
    if [ "$status" = "unhealthy" ] || [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
      echo "ERROR: $WS_SCHEDULER entered bad state: $status" >&2
      return 1
    fi
    if [ "$(date -u +%s)" -ge "$deadline" ]; then
      echo "ERROR: timed out waiting for $WS_SCHEDULER healthy (last=${status:-empty} pids=${pids:-none})" >&2
      return 1
    fi
    sleep "$WS_HEALTH_SLEEP"
  done
}

ws_run_bg_mode() {
  mkdir -p "$(dirname "$WS_BG_LOG")"
  if [ "$(systemctl is-active "${WS_BG_UNIT}.service" 2>/dev/null || true)" = "failed" ]; then
    systemctl reset-failed "${WS_BG_UNIT}.service" 2>/dev/null || true
  fi
  systemd-run --unit="$WS_BG_UNIT" --property=StandardOutput="append:$WS_BG_LOG" --property=StandardError="append:$WS_BG_LOG" \
    /bin/bash "$0" --apply-whoscored-auto
  echo "BG_UNIT=$WS_BG_UNIT"
  echo "BG_LOG=$WS_BG_LOG"
}

apply_whoscored_mode() {
  local auto_drain="${1:-0}"
  local dirty acc active_runs rc next_ts now_ts left ts bk dag_file
  local ws_bf_was_paused="t" deadline drain_row other_runs bf_busy
  WS_RESTORE_PAUSED=0
  dirty=$(git -C "$REPO" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: $REPO has tracked local modifications" >&2
    exit 1
  fi
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/whoscored-deliver.lock"
  flock -n 9 || { echo "ERROR: refusing WhoScored cutover — whoscored-deliver.lock is held" >&2; exit 1; }

  if [ -e "$STATE_DIR/whoscored-inflight" ]; then
    echo "ERROR: refusing WhoScored cutover — $STATE_DIR/whoscored-inflight exists (delivery awaiting acceptance)" >&2
    exit 1
  fi
  acc=$(cat "$STATE_DIR/whoscored-accepted" 2>/dev/null || true)
  if [[ ! "$acc" =~ ^[0-9a-f]{40}$ ]] || ! git -C "$REPO" cat-file -e "${acc}^{commit}" 2>/dev/null; then
    echo "ERROR: refusing WhoScored cutover — invalid whoscored-accepted SHA (${acc:-empty})" >&2
    exit 1
  fi

  if [ "$auto_drain" = "1" ]; then
    set +e
    active_runs=$(ws_sql "SELECT count(*) FROM dag_run WHERE dag_id <> 'dag_backfill_whoscored' AND state IN ('running','queued')" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$active_runs" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing WhoScored cutover — metadb query failed (rc=$rc, out=${active_runs:-empty})" >&2
      exit 1
    fi
    if [ "$active_runs" != "0" ]; then
      echo "ERROR: refusing WhoScored cutover — $active_runs active non-backfill dag_run(s) in $WS_METADB" >&2
      exit 1
    fi

    set +e
    next_ts=$(ws_sql "SELECT coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) FROM dag WHERE dag_id = 'dag_ingest_whoscored' AND NOT is_paused" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$next_ts" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing WhoScored cutover — next_dagrun query failed (rc=$rc)" >&2
      exit 1
    fi
    if [ "$next_ts" != "0" ]; then
      now_ts=$(date -u +%s)
      left=$(( next_ts - now_ts ))
      if [ "$left" -lt "$WS_MIN_MARGIN" ]; then
        echo "ERROR: refusing WhoScored cutover — next scheduled run in ${left}s (< ${WS_MIN_MARGIN}s)" >&2
        exit 1
      fi
    fi
  else
    set +e
    active_runs=$(docker exec "$WS_METADB" psql -U airflow -d airflow -At -c "SELECT count(*) FROM dag_run WHERE state IN ('running','queued')" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$active_runs" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing WhoScored cutover — metadb query failed (rc=$rc, out=${active_runs:-empty})" >&2
      exit 1
    fi
    if [ "$active_runs" != "0" ]; then
      echo "ERROR: refusing WhoScored cutover — $active_runs active dag_run(s) in $WS_METADB" >&2
      exit 1
    fi

    set +e
    next_ts=$(docker exec "$WS_METADB" psql -U airflow -d airflow -At -c "SELECT coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) FROM dag WHERE dag_id IN ('dag_ingest_whoscored','dag_backfill_whoscored') AND NOT is_paused" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$next_ts" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing WhoScored cutover — next_dagrun query failed (rc=$rc)" >&2
      exit 1
    fi
    if [ "$next_ts" != "0" ]; then
      now_ts=$(date -u +%s)
      left=$(( next_ts - now_ts ))
      if [ "$left" -lt "$WS_MIN_MARGIN" ]; then
        echo "ERROR: refusing WhoScored cutover — next scheduled run in ${left}s (< ${WS_MIN_MARGIN}s)" >&2
        exit 1
      fi
    fi
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2a-whoscored-$ts"
  mkdir -p "$bk" \
    "$WHOSCORED_CODE_DIR/releases" \
    "$WHOSCORED_CODE_DIR/dags" \
    "$WHOSCORED_STATE_DIR/logs" \
    "$WHOSCORED_STATE_DIR/spool" \
    "$WHOSCORED_STATE_DIR/circuit" \
    "$NEW_WS_OUT" \
    "$LIBEXEC_DIR/whoscored"
  echo "BACKUP_DIR=$bk"

  crontab -l > "$bk/crontab.before" 2>/dev/null || : > "$bk/crontab.before"
  [ -f "$LEGACY_WS_SCRIPT" ] && cp -a "$LEGACY_WS_SCRIPT" "$bk/whoscored-auto-deliver.sh.before"
  cp -a "$STATE_DIR"/whoscored-* "$bk/" 2>/dev/null || true

  if [ ! -e "$WHOSCORED_CODE_DIR/src/.git" ]; then
    git -C "$REPO" worktree add --detach "$WHOSCORED_CODE_DIR/src" "$acc"
  else
    git -C "$WHOSCORED_CODE_DIR/src" checkout -q -f --detach "$acc"
  fi
  ln -sfn "../src" "$WHOSCORED_CODE_DIR/releases/.current.tmp.$$"
  mv -Tf "$WHOSCORED_CODE_DIR/releases/.current.tmp.$$" "$WHOSCORED_CODE_DIR/releases/current"
  printf '%s\n' "$acc" | atomic_write "$WHOSCORED_CODE_DIR/releases/current-sha" 0644

  for dag_file in dag_ingest_whoscored.py dag_backfill_whoscored.py; do
    atomic_install "$WHOSCORED_CODE_DIR/src/dags/$dag_file" "$WHOSCORED_CODE_DIR/dags/$dag_file" 0644
  done
  if [ -f "$WHOSCORED_CODE_DIR/src/deploy/whoscored/.airflowignore" ]; then
    atomic_install "$WHOSCORED_CODE_DIR/src/deploy/whoscored/.airflowignore" "$WHOSCORED_CODE_DIR/dags/.airflowignore" 0644
  else
    atomic_install "$REPO/deploy/whoscored/.airflowignore" "$WHOSCORED_CODE_DIR/dags/.airflowignore" 0644
  fi

  for sub in logs spool circuit; do
    if [ -d "$LEGACY_WS_RUNTIME/$sub" ]; then
      cp -a --update=none "$LEGACY_WS_RUNTIME/$sub"/. "$WHOSCORED_STATE_DIR/$sub"/
    fi
    chown 50000:0 "$WHOSCORED_STATE_DIR/$sub" 2>/dev/null || true
  done
  if [ -d "$LEGACY_WS_DELIVERIES" ]; then
    cp -a --update=none "$LEGACY_WS_DELIVERIES"/. "$NEW_WS_OUT"/
  fi

  if [ "$auto_drain" = "1" ]; then
    set +e
    ws_bf_was_paused=$(ws_sql "SELECT is_paused FROM dag WHERE dag_id = 'dag_backfill_whoscored';" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || { [ "$ws_bf_was_paused" != "t" ] && [ "$ws_bf_was_paused" != "f" ]; }; then
      echo "ERROR: refusing WhoScored cutover — cannot read dag_backfill_whoscored is_paused (rc=$rc, got=${ws_bf_was_paused:-empty})" >&2
      exit 1
    fi
    printf '%s\n' "$ws_bf_was_paused" | atomic_write "$bk/ws_bf_was_paused.before" 0644

    ws_on_exit() {
      local exit_rc=$?
      if [ "${WS_RESTORE_PAUSED:-0}" = "1" ]; then
        set +e
        ws_sql "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" >/dev/null 2>&1 || true
      fi
      exit "$exit_rc"
    }
    if [ "$ws_bf_was_paused" = "f" ]; then
      WS_RESTORE_PAUSED=1
      trap ws_on_exit EXIT
      ws_sql "UPDATE dag SET is_paused=true WHERE dag_id='dag_backfill_whoscored';" >/dev/null
    fi

    echo "[$(date -u +%FT%TZ)] draining WhoScored backfill tasks (timeout=${WS_DRAIN_WAIT}s)"
    deadline=$(( $(date -u +%s) + WS_DRAIN_WAIT ))
    while :; do
      set +e
      drain_row=$(ws_sql "SELECT (SELECT count(*) FROM dag_run WHERE dag_id <> 'dag_backfill_whoscored' AND state IN ('running','queued')), (SELECT count(*) FROM task_instance WHERE dag_id = 'dag_backfill_whoscored' AND task_id <> 'wait_before_next_continuous_run' AND state IN ('running','queued','scheduled','up_for_retry','restarting'));" 2>/dev/null)
      rc=$?
      set -e
      if [ "$rc" -ne 0 ] || [[ ! "$drain_row" =~ ^[0-9]+\|[0-9]+$ ]]; then
        echo "ERROR: WhoScored drain query failed (rc=$rc, out=${drain_row:-empty})" >&2
        exit 1
      fi
      other_runs=${drain_row%|*}
      bf_busy=${drain_row#*|}
      if [ "$other_runs" != "0" ]; then
        echo "ERROR: refusing WhoScored cutover — $other_runs non-backfill dag_run(s) started during drain" >&2
        exit 1
      fi
      if [ "$bf_busy" = "0" ] && ! pgrep -f 'run_whoscored_scrape[r]\.py' >/dev/null 2>&1; then
        break
      fi
      if [ "$(date -u +%s)" -ge "$deadline" ]; then
        echo "ERROR: WhoScored drain timed out after ${WS_DRAIN_WAIT}s (last=$drain_row)" >&2
        exit 1
      fi
      sleep "$WS_DRAIN_SLEEP"
    done

    for sub in logs spool circuit; do
      if [ -d "$LEGACY_WS_RUNTIME/$sub" ]; then
        cp -a --update=none "$LEGACY_WS_RUNTIME/$sub"/. "$WHOSCORED_STATE_DIR/$sub"/
      fi
      chown 50000:0 "$WHOSCORED_STATE_DIR/$sub" 2>/dev/null || true
    done
    if [ -d "$LEGACY_WS_DELIVERIES" ]; then
      cp -a --update=none "$LEGACY_WS_DELIVERIES"/. "$NEW_WS_OUT"/
    fi
  fi

  atomic_install "$REPO/deploy/whoscored/auto_deliver.sh" "$NEW_CRON_WS" 0755
  atomic_install "$REPO/deploy/whoscored/safe_auto_deliver_guard.py" "$LIBEXEC_DIR/whoscored/safe_auto_deliver_guard.py" 0755
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644

  if [ ! -f "$WS_PROXY_HOST_FILE" ] && [ -f "$LEGACY_SHARED_PROXY_FILE" ]; then
    atomic_install "$LEGACY_SHARED_PROXY_FILE" "$WS_PROXY_HOST_FILE" 0640
  fi
  if [ -f "$WS_PROXY_HOST_FILE" ]; then
    WHOSCORED_CODE_DIR="$WHOSCORED_CODE_DIR" WHOSCORED_STATE_DIR="$WHOSCORED_STATE_DIR" \
      WHOSCORED_PROXY_HOST_FILE="$WS_PROXY_HOST_FILE" \
      docker compose -p whoscored-airflow --project-directory "$REPO" \
      -f "$REPO/deploy/whoscored/airflow.compose.yaml" \
      up -d --no-deps --force-recreate --no-build airflow-scheduler
  else
    WHOSCORED_CODE_DIR="$WHOSCORED_CODE_DIR" WHOSCORED_STATE_DIR="$WHOSCORED_STATE_DIR" \
      docker compose -p whoscored-airflow --project-directory "$REPO" \
      -f "$REPO/deploy/whoscored/airflow.compose.yaml" \
      up -d --no-deps --force-recreate --no-build airflow-scheduler
  fi

  if [ "$auto_drain" = "1" ]; then
    ws_wait_healthy
  fi

  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
  timeout 180 docker exec -w /opt/airflow/dags -e PYTHONDONTWRITEBYTECODE=1 "$WS_SCHEDULER" \
    python -c 'import dag_ingest_whoscored, dag_backfill_whoscored'
  ie_cnt=$(docker exec "$WS_METADB" psql -U airflow -d airflow -At -c "SELECT count(*) FROM import_error" 2>/dev/null || echo err)
  if [ "$ie_cnt" != "0" ]; then
    echo "ERROR: import_error count after WhoScored cutover = $ie_cnt" >&2
    exit 1
  fi

  if [ "$WS_RESTORE_PAUSED" = "1" ]; then
    ws_sql "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" >/dev/null
    WS_RESTORE_PAUSED=0
    trap - EXIT
  fi

  rewrite_crontab < "$bk/crontab.before" > "$bk/crontab.after"
  crontab "$bk/crontab.after"
  echo "APPLY_WHOSCORED_RESULT=OK"
}

cleanup_whoscored_legacy_mode() {
  local src_mount logs_mount cron_dump all_ids rc bad_mounts ts bk
  if [ -e "$STATE_DIR/whoscored-inflight" ]; then
    echo "ERROR: refusing cleanup — $STATE_DIR/whoscored-inflight exists" >&2
    exit 1
  fi
  src_mount=$(read_ws_mount /opt/whoscored-src)
  logs_mount=$(read_ws_mount /opt/airflow/logs)
  if [ "$src_mount" != "$WHOSCORED_CODE_DIR/src" ] || [ "$logs_mount" != "$WHOSCORED_STATE_DIR/logs" ]; then
    echo "ERROR: refusing cleanup — $WS_SCHEDULER mounts unexpected (src=${src_mount:-empty}, logs=${logs_mount:-empty})" >&2
    exit 1
  fi
  cron_dump=$(crontab -l 2>/dev/null || true)
  if printf '%s\n' "$cron_dump" | grep -qF "$OLD_CRON_WS"; then
    echo "ERROR: refusing cleanup — crontab still references $OLD_CRON_WS" >&2
    exit 1
  fi
  set +e
  all_ids=$(docker ps -a -q 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing cleanup — docker ps failed (rc=$rc)" >&2
    exit 1
  fi
  if [ -n "$all_ids" ]; then
    set +e
    # shellcheck disable=SC2086
    local inspect_out
    inspect_out=$(docker inspect --format '{{.Name}} {{range .Mounts}}{{.Source}} {{end}}' $all_ids 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ]; then
      echo "ERROR: refusing cleanup — docker inspect failed (rc=$rc)" >&2
      exit 1
    fi
    bad_mounts=$(printf '%s\n' "$inspect_out" | grep -F "$LEGACY_WS_RUNTIME" || true)
    if [ -n "$bad_mounts" ]; then
      echo "ERROR: refusing cleanup — container(s) still mount $LEGACY_WS_RUNTIME: $bad_mounts" >&2
      exit 1
    fi
  fi

  if [ -d "$LEGACY_WS_DELIVERIES" ]; then
    cp -a --update=none "$LEGACY_WS_DELIVERIES"/. "$NEW_WS_OUT"/
  fi
  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2a-whoscored-legacy-$ts"
  mkdir -p "$bk"
  cp -a "${LEGACY_WS_SCRIPT}"* "$bk/" 2>/dev/null || true
  if [ -d "$LEGACY_WS_RUNTIME" ]; then
    for item in "$LEGACY_WS_RUNTIME"/*; do
      [ -e "$item" ] || continue
      local b
      b=$(basename "$item")
      case "$b" in src|logs|spool|circuit) continue ;; esac
      cp -a "$item" "$bk/"
    done
  fi
  if [ -d "$LEGACY_WS_RUNTIME/src" ]; then
    git -C "$REPO" worktree remove --force "$LEGACY_WS_RUNTIME/src" 2>/dev/null || true
  fi
  for path in "$LEGACY_WS_RUNTIME" "$LEGACY_WS_DELIVERIES"; do
    if [ -e "$path" ]; then
      rm -rf "$path"
      echo "REMOVED_LEGACY_PATH=$path"
    fi
  done
  rm -f "${LEGACY_WS_SCRIPT}"*
  echo "LEGACY_BACKUP_DIR=$bk"
  echo "CLEANUP_WHOSCORED_LEGACY_RESULT=OK"
}

rollback_mode() {
  local bk="$1" f
  if [ -z "$bk" ] || [ ! -d "$bk" ]; then
    echo "ERROR: rollback requires an existing BACKUP_DIR" >&2
    exit 2
  fi
  [ -f "$bk/crontab.before" ] && crontab "$bk/crontab.before"
  for f in status_page.py empty_runs_watch.py hourly_state.py platform_backup.sh; do
    [ -f "$bk/$f.before" ] && atomic_install "$bk/$f.before" "$WATCHDOG_DIR/$f" 0755
  done
  [ -f "$bk/dpf-watchdog-varlib.before" ] && atomic_install "$bk/dpf-watchdog-varlib.before" "$LOGROTATE_FILE" 0644
  [ -f "$bk/whoscored-auto-deliver.sh.before" ] && atomic_install "$bk/whoscored-auto-deliver.sh.before" "$LEGACY_WS_SCRIPT" 0755
  if [ -d "$LEGACY_WS_RUNTIME" ] && [ "$(read_ws_mount /opt/whoscored-src)" = "$WHOSCORED_CODE_DIR/src" ]; then
    echo "WARNING: $WS_SCHEDULER still mounts $WHOSCORED_CODE_DIR/src; run compose up with WHOSCORED_CODE_DIR=$LEGACY_WS_RUNTIME WHOSCORED_STATE_DIR=$LEGACY_WS_RUNTIME to revert mounts" >&2
  fi
  echo "ROLLBACK_RESULT=OK"
}

case "$MODE" in
  --check) check_mode ;;
  --apply-archive) apply_archive_mode ;;
  --apply-whoscored) apply_whoscored_mode 0 ;;
  --apply-whoscored-auto) apply_whoscored_mode 1 ;;
  --apply-whoscored-bg) ws_run_bg_mode ;;
  --cleanup-whoscored-legacy|--cleanup-ws-legacy) cleanup_whoscored_legacy_mode ;;
  --rollback) rollback_mode "$ROLLBACK_DIR" ;;
  *)
    echo "Usage: $0 [--check | --apply-archive | --apply-whoscored | --apply-whoscored-auto | --apply-whoscored-bg | --cleanup-whoscored-legacy | --cleanup-ws-legacy | --rollback <BACKUP_DIR>]" >&2
    exit 2
    ;;
esac
