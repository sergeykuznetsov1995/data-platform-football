#!/usr/bin/env bash
# Stage 4 Wave 2b cutover (#2882):
#   Migrate Transfermarkt durable runtime (/root/transfermarkt-runtime) and ClubElo gateway
#   (/root/clubelo-runtime) into the 3-layer layout (/opt/, /var/lib/dpf/, /etc/data-platform/,
#   /usr/local/libexec/) and apply compose pids: 4096 limits.
# Modes:
#   --check                 Read-only inspection (default)
#   --apply-clubelo-gw      Fail-closed migration of clubelo-gw to /opt/clubelo + /var/lib/dpf/clubelo + /etc/data-platform
#   --apply-transfermarkt   Fail-closed migration of Transfermarkt runtime to /var/lib/dpf/transfermarkt + /etc/data-platform
#   --apply-all             Run --apply-clubelo-gw then --apply-transfermarkt
#   --cleanup-legacy        Fail-closed removal of /root/transfermarkt-runtime and /root/clubelo-runtime
#   --rollback <BACKUP_DIR> Restore backed-up status_page.py, logrotate, and .prev env files from BACKUP_DIR
set -euo pipefail

MODE="${1:---check}"
ROLLBACK_DIR="${2:-}"

REPO="${REPO:-/root/data-platform-football}"
WATCHDOG_DIR="${WATCHDOG_DIR:-/root/watchdog}"
STATE_DIR="${STATE_DIR:-$WATCHDOG_DIR/state}"
LIBEXEC_DIR="${LIBEXEC_DIR:-/usr/local/libexec}"
VARLIB_DPF="${VARLIB_DPF:-/var/lib/dpf}"
ETC_DPF="${ETC_DPF:-/etc/data-platform}"
BACKUP_ROOT="${BACKUP_ROOT:-$VARLIB_DPF/watchdog/backups}"
LOGROTATE_FILE="${LOGROTATE_FILE:-/etc/logrotate.d/dpf-watchdog-varlib}"

LEGACY_TM_RUNTIME="${LEGACY_TM_RUNTIME:-/root/transfermarkt-runtime}"
NEW_TM_RUNTIME="${NEW_TM_RUNTIME:-$VARLIB_DPF/transfermarkt}"
TM_ENV_FILE="${TM_ENV_FILE:-$ETC_DPF/transfermarkt.env}"
TM_RELEASES_DIR="${TM_RELEASES_DIR:-/opt/transfermarkt/releases}"
NEW_TM_POOL_FILE="${NEW_TM_POOL_FILE:-$ETC_DPF/transfermarkt-proxy-pool.decodo.json}"
NEW_TM_HISTORY_POOL_FILE="${NEW_TM_HISTORY_POOL_FILE:-$ETC_DPF/transfermarkt-proxy-pool.decodo.history.json}"
TM_SCHEDULER="${TM_SCHEDULER:-transfermarkt-airflow-scheduler}"
TM_METADB="${TM_METADB:-transfermarkt-airflow-metadb}"
TM_GW="${TM_GW:-transfermarkt_gw}"

LEGACY_CLUBELO_RUNTIME="${LEGACY_CLUBELO_RUNTIME:-/root/clubelo-runtime}"
NEW_CLUBELO_RELEASES="${NEW_CLUBELO_RELEASES:-/opt/clubelo/releases}"
NEW_CLUBELO_GW_STATE="${NEW_CLUBELO_GW_STATE:-$VARLIB_DPF/clubelo/gateway-state}"
CLUBELO_GW_ENV="${CLUBELO_GW_ENV:-$ETC_DPF/clubelo-gateway.env}"
CLUBELO_GW_CONTAINER="${CLUBELO_GW_CONTAINER:-clubelo-gw-clubelo_proxy_filter-1}"
CLUBELO_MIN_MARGIN="${CLUBELO_MIN_MARGIN:-600}"

SHARED_POSTGRES="${SHARED_POSTGRES:-postgres}"
SHARED_SCHEDULER="${SHARED_SCHEDULER:-airflow-scheduler}"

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

atomic_symlink() {
  local target="$1" link_path="$2" tmp
  mkdir -p "$(dirname "$link_path")"
  tmp="$(dirname "$link_path")/.$(basename "$link_path").tmp.$$"
  ln -sfn "$target" "$tmp"
  mv -Tf "$tmp" "$link_path"
}

set_env_key() {
  local file="$1" key="$2" value="$3" only_if_present="${4:-0}"
  python3 - "$file" "$key" "$value" "$only_if_present" <<'PY'
import os
import stat
import sys
import tempfile

path, key, value, only_if_present = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4] == "1"
with open(path, "r", encoding="utf-8") as fh:
    lines = fh.read().splitlines(keepends=True)
prefix = key + "="
found = False
out = []
for line in lines:
    if line.startswith(prefix):
        eol = "\n" if line.endswith("\n") else ""
        out.append(f"{key}={value}{eol}")
        found = True
    else:
        out.append(line)
if not found:
    if only_if_present:
        sys.exit(0)
    if out and not out[-1].endswith("\n"):
        out[-1] += "\n"
    out.append(f"{key}={value}\n")
dir_name = os.path.dirname(os.path.abspath(path))
fd, tmp = tempfile.mkstemp(prefix=".envupd-", dir=dir_name)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.writelines(out)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp, stat.S_IRUSR | stat.S_IWUSR)
    os.replace(tmp, path)
finally:
    if os.path.exists(tmp):
        os.unlink(tmp)
PY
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

read_container_mount() {
  local container="$1" dest="$2"
  docker inspect "$container" \
    --format "{{range .Mounts}}{{if eq .Destination \"$dest\"}}{{.Source}}{{end}}{{end}}" 2>/dev/null || true
}

read_container_pids() {
  local container="$1"
  docker inspect "$container" --format '{{.HostConfig.PidsLimit}}' 2>/dev/null || true
}

read_container_health() {
  local container="$1"
  docker inspect "$container" --format '{{.State.Health.Status}}' 2>/dev/null || true
}

file_status() {
  local p="$1"
  if [ -e "$p" ]; then
    echo "present($(stat -c %a "$p" 2>/dev/null || echo ?))"
  else
    echo "absent"
  fi
}

check_repo_clean() {
  local dirty
  dirty=$(git -C "$REPO" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: $REPO has tracked local modifications" >&2
    exit 1
  fi
}

sync_watchdog_and_logrotate() {
  local bk="$1"
  [ -f "$WATCHDOG_DIR/status_page.py" ] && cp -a "$WATCHDOG_DIR/status_page.py" "$bk/status_page.py.before"
  [ -f "$LOGROTATE_FILE" ] && cp -a "$LOGROTATE_FILE" "$bk/dpf-watchdog-varlib.before"
  atomic_install "$REPO/deploy/watchdog/status_page.py" "$WATCHDOG_DIR/status_page.py" 0755
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644
  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
}

check_mode() {
  local tm_active clubelo_active
  echo "=== Stage 4 Wave 2b check (read-only) ==="
  echo "REPO=$REPO HEAD=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo missing)"
  echo "TM_SCHED_LOGS_MOUNT=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/logs)"
  echo "TM_SCHED_GW_STATE_MOUNT=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/gateway-state)"
  echo "TM_SCHED_PIDS_LIMIT=$(read_container_pids "$TM_SCHEDULER")"
  echo "TM_GW_STATE_MOUNT=$(read_container_mount "$TM_GW" /opt/airflow/logs/proxy_filter)"
  echo "TM_GW_PIDS_LIMIT=$(read_container_pids "$TM_GW")"
  echo "TM_RELEASES_CURRENT=$(readlink "$TM_RELEASES_DIR/current" 2>/dev/null || echo absent)"
  echo "LEGACY_TM_RUNTIME=$([ -d "$LEGACY_TM_RUNTIME" ] && echo present || echo absent)"
  echo "NEW_TM_RUNTIME=$([ -d "$NEW_TM_RUNTIME" ] && echo present || echo absent)"
  echo "TM_ENV_FILE=$(file_status "$TM_ENV_FILE")"
  echo "NEW_TM_POOL_FILE=$(file_status "$NEW_TM_POOL_FILE")"
  echo "NEW_TM_HISTORY_POOL_FILE=$(file_status "$NEW_TM_HISTORY_POOL_FILE")"
  echo "TM_OFF_LEGACY=$([ -e "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.off" ] && echo present || echo absent)"
  echo "TM_OFF_NEW=$([ -e "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.off" ] && echo present || echo absent)"
  echo "TM_INFLIGHT_LEGACY=$([ -e "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-inflight" ] && echo present || echo absent)"
  echo "TM_INFLIGHT_NEW=$([ -e "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-inflight" ] && echo present || echo absent)"
  echo "TM_DRAIN_LEGACY=$([ -e "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-drain.env" ] && echo present || echo absent)"
  echo "TM_DRAIN_NEW=$([ -e "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-drain.env" ] && echo present || echo absent)"
  echo "LIBEXEC_TM_AUTO=$([ -x "$LIBEXEC_DIR/transfermarkt/auto_deliver.sh" ] && echo installed || echo missing)"
  echo "LIBEXEC_TM_ROTATE=$([ -x "$LIBEXEC_DIR/transfermarkt/rotate_state.sh" ] && echo installed || echo missing)"
  echo "LIBEXEC_TM_GUARD=$([ -x "$LIBEXEC_DIR/transfermarkt/safe_auto_deliver_guard.py" ] && echo installed || echo missing)"
  tm_active=$(docker exec "$TM_METADB" psql -U airflow -d airflow -At -c "SELECT (SELECT count(*) FROM dag_run WHERE state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE state IN ('queued','running','restarting'));" 2>/dev/null || echo err)
  echo "TM_ACTIVE_RUNS_AND_TASKS=$tm_active"

  echo "CLUBELO_GW_REPO_MOUNT=$(read_container_mount "$CLUBELO_GW_CONTAINER" /opt/clubelo-repo)"
  echo "CLUBELO_GW_STATE_MOUNT=$(read_container_mount "$CLUBELO_GW_CONTAINER" /var/lib/clubelo-gw)"
  echo "CLUBELO_GW_PIDS_LIMIT=$(read_container_pids "$CLUBELO_GW_CONTAINER")"
  echo "CLUBELO_RELEASES_CURRENT=$(readlink "$NEW_CLUBELO_RELEASES/current" 2>/dev/null || echo absent)"
  echo "LEGACY_CLUBELO_RUNTIME=$([ -d "$LEGACY_CLUBELO_RUNTIME" ] && echo present || echo absent)"
  echo "NEW_CLUBELO_GW_STATE=$([ -d "$NEW_CLUBELO_GW_STATE" ] && echo present || echo absent)"
  echo "CLUBELO_GW_ENV=$(file_status "$CLUBELO_GW_ENV")"
  echo "LEGACY_CLUBELO_GW_ENV=$(file_status "$LEGACY_CLUBELO_RUNTIME/gateway/gateway.env")"
  clubelo_active=$(docker exec "$SHARED_POSTGRES" psql -U airflow -d airflow -At -c "SELECT count(*) FROM dag_run WHERE dag_id LIKE '%clubelo%' AND state IN ('running','queued');" 2>/dev/null || echo err)
  echo "CLUBELO_ACTIVE_DAG_RUNS=$clubelo_active"
  echo "LOGROTATE_HAS_TM=$(grep -qs "$NEW_TM_RUNTIME/deploy.log" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "CHECK_RESULT=OK"
}

apply_clubelo_gw_mode() {
  local active_runs rc next_ts now_ts left old_repo old_state sha dest tmp_dest ts bk env_src env_bak old_compose mem pids health
  check_repo_clean
  for rel in deploy/clubelo/gateway.compose.yaml deploy/watchdog/status_page.py; do
    if [ ! -f "$REPO/$rel" ]; then
      echo "ERROR: missing required file $REPO/$rel" >&2
      exit 1
    fi
  done

  set +e
  active_runs=$(docker exec "$SHARED_POSTGRES" psql -U airflow -d airflow -At -c "SELECT count(*) FROM dag_run WHERE dag_id LIKE '%clubelo%' AND state IN ('running','queued');" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$active_runs" =~ ^[0-9]+$ ]]; then
    echo "ERROR: refusing ClubElo gateway cutover — metadb query failed (rc=$rc, out=${active_runs:-empty})" >&2
    exit 1
  fi
  if [ "$active_runs" != "0" ]; then
    echo "ERROR: refusing ClubElo gateway cutover — $active_runs active ClubElo dag_run(s)" >&2
    exit 1
  fi

  set +e
  next_ts=$(docker exec "$SHARED_POSTGRES" psql -U airflow -d airflow -At -c "SELECT coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) FROM dag WHERE dag_id IN ('dag_ingest_clubelo','dag_transform_clubelo_silver') AND NOT is_paused" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$next_ts" =~ ^[0-9]+$ ]]; then
    echo "ERROR: refusing ClubElo gateway cutover — next_dagrun query failed (rc=$rc)" >&2
    exit 1
  fi
  if [ "$next_ts" != "0" ]; then
    now_ts=$(date -u +%s)
    left=$(( next_ts - now_ts ))
    if [ "$left" -lt "$CLUBELO_MIN_MARGIN" ]; then
      echo "ERROR: refusing ClubElo gateway cutover — next scheduled run in ${left}s (< ${CLUBELO_MIN_MARGIN}s)" >&2
      exit 1
    fi
  fi

  old_repo=$(read_container_mount "$CLUBELO_GW_CONTAINER" /opt/clubelo-repo)
  old_state=$(read_container_mount "$CLUBELO_GW_CONTAINER" /var/lib/clubelo-gw)
  if [ -z "$old_repo" ] || [ ! -d "$old_repo" ]; then
    echo "ERROR: refusing ClubElo gateway cutover — active /opt/clubelo-repo mount missing (${old_repo:-empty})" >&2
    exit 1
  fi
  if [ -z "$old_state" ] || [ ! -d "$old_state" ]; then
    echo "ERROR: refusing ClubElo gateway cutover — active /var/lib/clubelo-gw mount missing (${old_state:-empty})" >&2
    exit 1
  fi

  env_src=""
  if [ -r "$CLUBELO_GW_ENV" ]; then
    env_src="$CLUBELO_GW_ENV"
  elif [ -r "$LEGACY_CLUBELO_RUNTIME/gateway/gateway.env" ]; then
    env_src="$LEGACY_CLUBELO_RUNTIME/gateway/gateway.env"
  else
    echo "ERROR: refusing ClubElo gateway cutover — no readable gateway env file" >&2
    exit 1
  fi

  sha=$(git -C "$old_repo" --no-optional-locks rev-parse HEAD 2>/dev/null || true)
  if [[ ! "$sha" =~ ^[0-9a-f]{7,40}$ ]]; then
    local base
    base=$(basename "$old_repo")
    if [[ "$base" =~ ^release-([0-9a-f]{7,40})$ ]]; then
      sha="${BASH_REMATCH[1]}"
    elif [[ "$base" =~ ^[0-9a-f]{7,40}$ ]]; then
      sha="$base"
    else
      echo "ERROR: refusing ClubElo gateway cutover — cannot determine release SHA from $old_repo" >&2
      exit 1
    fi
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2b-clubelo-$ts"
  mkdir -p "$bk" "$NEW_CLUBELO_RELEASES" "$NEW_CLUBELO_GW_STATE" "$ETC_DPF"
  echo "BACKUP_DIR=$bk"

  dest="$NEW_CLUBELO_RELEASES/release-$sha"
  if [ ! -d "$dest" ]; then
    tmp_dest="$NEW_CLUBELO_RELEASES/.release-${sha}.tmp.$$"
    rm -rf "$tmp_dest"
    cp -a "$old_repo" "$tmp_dest"
    chmod 755 "$tmp_dest"
    mv "$tmp_dest" "$dest"
  fi
  atomic_symlink "release-$sha" "$NEW_CLUBELO_RELEASES/current"

  if [ "$old_state" != "$NEW_CLUBELO_GW_STATE" ]; then
    cp -a --update=none "$old_state"/. "$NEW_CLUBELO_GW_STATE"/
  fi
  chown 50000:0 "$NEW_CLUBELO_GW_STATE" 2>/dev/null || true
  chmod 0750 "$NEW_CLUBELO_GW_STATE"

  env_bak="${CLUBELO_GW_ENV}.prev-stage4-wave2b-$ts"
  cp -p "$env_src" "$env_bak"
  chmod 0600 "$env_bak"
  printf '%s\n' "$env_bak" | atomic_write "$bk/clubelo_env_backup_path.txt" 0600

  old_compose=$(docker inspect "$CLUBELO_GW_CONTAINER" --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' 2>/dev/null || true)
  old_workdir=$(docker inspect "$CLUBELO_GW_CONTAINER" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true)
  [ -n "$old_compose" ] && printf '%s\n' "$old_compose" | atomic_write "$bk/clubelo_old_compose.txt" 0644

  CLUBELO_ROLLBACK_ARMED=1
  clubelo_on_exit() {
    local exit_rc=$?
    if [ "${CLUBELO_ROLLBACK_ARMED:-0}" = "1" ] && [ "$exit_rc" -ne 0 ]; then
      set +e
      echo "ERROR: ClubElo gateway cutover failed (rc=$exit_rc); rolling back..." >&2
      cp -p "$env_bak" "$CLUBELO_GW_ENV"
      chmod 0600 "$CLUBELO_GW_ENV"
      local rb_compose="$REPO/deploy/clubelo/gateway.compose.yaml"
      local rb_workdir="$REPO"
      if [ -n "$old_compose" ] && [ -f "$old_compose" ]; then
        rb_compose="$old_compose"
        if [ -n "$old_workdir" ] && [ -d "$old_workdir" ]; then
          rb_workdir="$old_workdir"
        fi
      fi
      docker compose -p clubelo-gw --project-directory "$rb_workdir" \
        -f "$rb_compose" --env-file "$CLUBELO_GW_ENV" \
        up -d --no-deps --force-recreate clubelo_proxy_filter >&2
    fi
    exit "$exit_rc"
  }
  trap clubelo_on_exit EXIT

  if [ "$env_src" != "$CLUBELO_GW_ENV" ]; then
    cp -p "$env_src" "$CLUBELO_GW_ENV"
    chmod 0600 "$CLUBELO_GW_ENV"
  fi
  set_env_key "$CLUBELO_GW_ENV" CLUBELO_RELEASE_ROOT "$dest"
  set_env_key "$CLUBELO_GW_ENV" CLUBELO_GATEWAY_STATE_HOST_DIR "$NEW_CLUBELO_GW_STATE"

  docker stop "$CLUBELO_GW_CONTAINER" >/dev/null
  if [ "$old_state" != "$NEW_CLUBELO_GW_STATE" ]; then
    cp -af "$old_state"/. "$NEW_CLUBELO_GW_STATE"/
  fi
  chown 50000:0 "$NEW_CLUBELO_GW_STATE" 2>/dev/null || true
  chmod 0750 "$NEW_CLUBELO_GW_STATE"

  docker compose -p clubelo-gw --project-directory "$REPO" \
    -f "$REPO/deploy/clubelo/gateway.compose.yaml" --env-file "$CLUBELO_GW_ENV" \
    up -d --no-deps --force-recreate clubelo_proxy_filter

  health=""
  for _ in $(seq 1 12); do
    health=$(read_container_health "$CLUBELO_GW_CONTAINER")
    [ "$health" = "healthy" ] && break
    sleep 5
  done
  if [ "$health" != "healthy" ]; then
    echo "ERROR: $CLUBELO_GW_CONTAINER did not become healthy (status=${health:-empty})" >&2
    exit 1
  fi
  if [ "$(read_container_mount "$CLUBELO_GW_CONTAINER" /opt/clubelo-repo)" != "$dest" ]; then
    echo "ERROR: $CLUBELO_GW_CONTAINER /opt/clubelo-repo mount mismatch" >&2
    exit 1
  fi
  if [ "$(read_container_mount "$CLUBELO_GW_CONTAINER" /var/lib/clubelo-gw)" != "$NEW_CLUBELO_GW_STATE" ]; then
    echo "ERROR: $CLUBELO_GW_CONTAINER /var/lib/clubelo-gw mount mismatch" >&2
    exit 1
  fi
  mem=$(docker inspect "$CLUBELO_GW_CONTAINER" --format '{{.HostConfig.Memory}}' 2>/dev/null || true)
  pids=$(read_container_pids "$CLUBELO_GW_CONTAINER")
  if [ "$mem" != "1073741824" ]; then
    echo "ERROR: $CLUBELO_GW_CONTAINER HostConfig.Memory=$mem (expected 1073741824)" >&2
    exit 1
  fi
  if [ "$pids" != "4096" ]; then
    echo "ERROR: $CLUBELO_GW_CONTAINER HostConfig.PidsLimit=$pids (expected 4096)" >&2
    exit 1
  fi
  if [ "$(docker inspect "$SHARED_SCHEDULER" --format '{{.State.Running}}' 2>/dev/null || true)" = "true" ]; then
    timeout 30 docker exec "$SHARED_SCHEDULER" python -c 'import urllib.request; urllib.request.urlopen("http://clubelo_proxy_filter:8899/health", timeout=10).read()'
  fi

  sync_watchdog_and_logrotate "$bk"
  CLUBELO_ROLLBACK_ARMED=0
  trap - EXIT
  echo "CLUBELO_RELEASE_ROOT=$dest"
  echo "CLUBELO_GW_STATE=$NEW_CLUBELO_GW_STATE"
  echo "APPLY_CLUBELO_GW_RESULT=OK"
}

check_lock_free() {
  local lf="$1"
  if [ -f "$lf" ]; then
    exec 8<"$lf"
    if ! flock -n 8; then
      exec 8>&-
      echo "ERROR: refusing Transfermarkt cutover — lock is held: $lf" >&2
      exit 1
    fi
    exec 8>&-
  fi
}

query_tm_busy() {
  local out rc
  set +e
  out=$(docker exec "$TM_METADB" psql -U airflow -d airflow -At -c "SELECT (SELECT count(*) FROM dag_run WHERE state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE state IN ('queued','running','restarting'));" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$out" =~ ^[0-9]+$ ]]; then
    echo "ERROR: refusing Transfermarkt cutover — metadb query failed (rc=$rc, out=${out:-empty})" >&2
    exit 1
  fi
  echo "$out"
}

apply_transfermarkt_mode() {
  local busy master_sha sha8 new_release old_release ts bk env_bak off_was_present
  local src_pool src_hist new_sched_logs new_sched_gw new_gw_state pids_sched pids_gw
  check_repo_clean
  for rel in \
    deploy/transfermarkt/env.sh \
    deploy/transfermarkt/freeze_release.sh \
    deploy/transfermarkt/deploy.sh \
    deploy/transfermarkt/auto_deliver.sh \
    deploy/transfermarkt/rotate_state.sh \
    deploy/transfermarkt/safe_auto_deliver_guard.py \
    deploy/transfermarkt/airflow.compose.yaml \
    deploy/transfermarkt/gateway.compose.yaml \
    deploy/watchdog/status_page.py; do
    if [ ! -f "$REPO/$rel" ]; then
      echo "ERROR: missing required file $REPO/$rel" >&2
      exit 1
    fi
  done
  if [ ! -r "$TM_ENV_FILE" ]; then
    echo "ERROR: refusing Transfermarkt cutover — unreadable $TM_ENV_FILE" >&2
    exit 1
  fi

  # shellcheck disable=SC1090
  . "$REPO/deploy/transfermarkt/env.sh"
  transfermarkt_load_env "$TM_ENV_FILE" || exit 2
  old_release="${TRANSFERMARKT_RELEASE_ROOT:?TRANSFERMARKT_RELEASE_ROOT missing in $TM_ENV_FILE}"
  if [ ! -d "$old_release" ]; then
    echo "ERROR: refusing Transfermarkt cutover — old release dir missing: $old_release" >&2
    exit 1
  fi

  for marker in \
    "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-inflight" \
    "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-inflight" \
    "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-drain.env" \
    "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-drain.env"; do
    if [ -e "$marker" ]; then
      echo "ERROR: refusing Transfermarkt cutover — active marker exists: $marker" >&2
      exit 1
    fi
  done
  for lf in \
    "$LEGACY_TM_RUNTIME/deploy.lock" \
    "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.lock" \
    "$NEW_TM_RUNTIME/deploy.lock" \
    "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.lock"; do
    check_lock_free "$lf"
  done

  busy=$(query_tm_busy)
  if [ "$busy" != "0" ]; then
    echo "ERROR: refusing Transfermarkt cutover — $busy active dag_run/task_instance in $TM_METADB" >&2
    exit 1
  fi

  master_sha=$(git -C "$REPO" rev-parse HEAD)
  sha8="${master_sha:0:8}"
  new_release="$TM_RELEASES_DIR/release-$sha8"
  if [ ! -d "$new_release" ]; then
    TRANSFERMARKT_ENV_FILE="$TM_ENV_FILE" bash "$REPO/deploy/transfermarkt/freeze_release.sh" "$master_sha"
  fi
  if [ "$(git -C "$new_release" --no-optional-locks rev-parse HEAD 2>/dev/null || true)" != "$master_sha" ]; then
    echo "ERROR: $new_release HEAD does not match $master_sha" >&2
    exit 1
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2b-tm-$ts"
  mkdir -p "$bk" "$ETC_DPF"
  mkdir -p "$NEW_TM_RUNTIME" "$NEW_TM_RUNTIME/auto-deliver" "$NEW_TM_RUNTIME/logs" "$NEW_TM_RUNTIME/gateway-state"
  chmod 0700 "$NEW_TM_RUNTIME" "$NEW_TM_RUNTIME/auto-deliver"
  chmod 0750 "$NEW_TM_RUNTIME/logs" "$NEW_TM_RUNTIME/gateway-state"
  chown 50000:0 "$NEW_TM_RUNTIME/logs" "$NEW_TM_RUNTIME/gateway-state" 2>/dev/null || true
  echo "BACKUP_DIR=$bk"

  env_bak="${TM_ENV_FILE}.prev-stage4-wave2b-$ts"
  cp -p "$TM_ENV_FILE" "$env_bak"
  chmod 0600 "$env_bak"
  printf '%s\n' "$env_bak" | atomic_write "$bk/tm_env_backup_path.txt" 0600
  printf '%s\n' "$old_release" | atomic_write "$bk/tm_old_release.txt" 0644

  off_was_present=0
  [ -e "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.off" ] && off_was_present=1

  : > "$bk/precopy.stamp"
  if [ -d "$LEGACY_TM_RUNTIME" ] && [ "$LEGACY_TM_RUNTIME" != "$NEW_TM_RUNTIME" ]; then
    for sub in logs gateway-state auto-deliver; do
      if [ -d "$LEGACY_TM_RUNTIME/$sub" ]; then
        cp -a --update=none "$LEGACY_TM_RUNTIME/$sub"/. "$NEW_TM_RUNTIME/$sub"/
      fi
    done
    [ -f "$LEGACY_TM_RUNTIME/deploy.log" ] && cp -a --update=none "$LEGACY_TM_RUNTIME/deploy.log" "$NEW_TM_RUNTIME/deploy.log"
  fi

  src_pool="${TRANSFERMARKT_PROXY_POOL_FILE:-$LEGACY_TM_RUNTIME/proxy-pool.decodo.json}"
  if [ -f "$src_pool" ] && [ "$src_pool" != "$NEW_TM_POOL_FILE" ]; then
    cp -p "$src_pool" "$NEW_TM_POOL_FILE"
    chmod 0600 "$NEW_TM_POOL_FILE"
  fi
  src_hist="${TRANSFERMARKT_BACKFILL_PROXY_POOL_FILE:-$LEGACY_TM_RUNTIME/proxy-pool.decodo.history.json}"
  if [ -f "$src_hist" ] && [ "$src_hist" != "$NEW_TM_HISTORY_POOL_FILE" ]; then
    cp -p "$src_hist" "$NEW_TM_HISTORY_POOL_FILE"
    chmod 0600 "$NEW_TM_HISTORY_POOL_FILE"
  fi

  busy=$(query_tm_busy)
  if [ "$busy" != "0" ]; then
    echo "ERROR: refusing Transfermarkt cutover — became busy ($busy) before delta sync" >&2
    exit 1
  fi

  if [ -d "$LEGACY_TM_RUNTIME" ] && [ "$LEGACY_TM_RUNTIME" != "$NEW_TM_RUNTIME" ]; then
    if [ -d "$LEGACY_TM_RUNTIME/gateway-state" ]; then
      cp -af "$LEGACY_TM_RUNTIME/gateway-state"/. "$NEW_TM_RUNTIME/gateway-state"/
    fi
    if [ -d "$LEGACY_TM_RUNTIME/auto-deliver" ]; then
      cp -af "$LEGACY_TM_RUNTIME/auto-deliver"/. "$NEW_TM_RUNTIME/auto-deliver"/
    fi
    [ -f "$LEGACY_TM_RUNTIME/deploy.log" ] && cp -af "$LEGACY_TM_RUNTIME/deploy.log" "$NEW_TM_RUNTIME/deploy.log"
    if [ -d "$LEGACY_TM_RUNTIME/logs" ]; then
      if [ -n "$(find "$LEGACY_TM_RUNTIME/logs" -newer "$bk/precopy.stamp" \( -type d -o -type f -o -type l \) -print -quit 2>/dev/null)" ]; then
        (
          cd "$LEGACY_TM_RUNTIME/logs"
          find . -newer "$bk/precopy.stamp" \( -type d -o -type f -o -type l \) -print0 \
            | tar --null --no-recursion --files-from=- -cf -
        ) | tar -xf - -C "$NEW_TM_RUNTIME/logs"
        find "$NEW_TM_RUNTIME/logs" -newer "$bk/precopy.stamp" -type d -exec chown 50000:0 {} + 2>/dev/null || true
      fi
    fi
  fi
  chmod 0700 "$NEW_TM_RUNTIME" "$NEW_TM_RUNTIME/auto-deliver"
  chmod 0750 "$NEW_TM_RUNTIME/logs" "$NEW_TM_RUNTIME/gateway-state"
  chown 50000:0 "$NEW_TM_RUNTIME/logs" "$NEW_TM_RUNTIME/gateway-state" 2>/dev/null || true
  if [ -f "$NEW_TM_RUNTIME/deploy.log" ]; then
    chmod 0600 "$NEW_TM_RUNTIME/deploy.log"
  fi
  if [ "$off_was_present" = "1" ] && [ ! -e "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-auto-deliver.off" ]; then
    echo "ERROR: failed to preserve transfermarkt-auto-deliver.off" >&2
    exit 1
  fi

  TM_ROLLBACK_ARMED=1
  tm_on_exit() {
    local exit_rc=$?
    if [ "${TM_ROLLBACK_ARMED:-0}" = "1" ] && [ "$exit_rc" -ne 0 ]; then
      set +e
      echo "ERROR: Transfermarkt cutover failed (rc=$exit_rc); rolling back..." >&2
      cp -p "$env_bak" "$TM_ENV_FILE"
      chmod 0600 "$TM_ENV_FILE"
      TRANSFERMARKT_ENV_FILE="$TM_ENV_FILE" bash "$old_release/deploy/transfermarkt/deploy.sh" "$old_release" >&2
    fi
    exit "$exit_rc"
  }
  trap tm_on_exit EXIT

  set_env_key "$TM_ENV_FILE" TRANSFERMARKT_RUNTIME_DIR "$NEW_TM_RUNTIME"
  case "${TRANSFERMARKT_PROXY_POOL_FILE:-}" in
    "$LEGACY_TM_RUNTIME"/*) set_env_key "$TM_ENV_FILE" TRANSFERMARKT_PROXY_POOL_FILE "$NEW_TM_POOL_FILE" ;;
  esac
  if [ -n "${TRANSFERMARKT_BACKFILL_PROXY_POOL_FILE:-}" ]; then
    case "$TRANSFERMARKT_BACKFILL_PROXY_POOL_FILE" in
      "$LEGACY_TM_RUNTIME"/*) set_env_key "$TM_ENV_FILE" TRANSFERMARKT_BACKFILL_PROXY_POOL_FILE "$NEW_TM_HISTORY_POOL_FILE" ;;
    esac
  fi
  set_env_key "$TM_ENV_FILE" TRANSFERMARKT_AUTO_STATE_DIR "$NEW_TM_RUNTIME/auto-deliver" 1
  set_env_key "$TM_ENV_FILE" TRANSFERMARKT_AUTO_LOG "$NEW_TM_RUNTIME/auto-deliver/auto_deliver.log" 1
  set_env_key "$TM_ENV_FILE" TRANSFERMARKT_DEPLOY_LOCK "$NEW_TM_RUNTIME/deploy.lock" 1

  TRANSFERMARKT_ENV_FILE="$TM_ENV_FILE" bash "$new_release/deploy/transfermarkt/deploy.sh" "$new_release" "$old_release"
  atomic_symlink "release-$sha8" "$TM_RELEASES_DIR/current"

  new_sched_logs=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/logs)
  new_sched_gw=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/gateway-state)
  new_gw_state=$(read_container_mount "$TM_GW" /opt/airflow/logs/proxy_filter)
  pids_sched=$(read_container_pids "$TM_SCHEDULER")
  pids_gw=$(read_container_pids "$TM_GW")
  if [ "$new_sched_logs" != "$NEW_TM_RUNTIME/logs" ] || [ "$new_sched_gw" != "$NEW_TM_RUNTIME/gateway-state" ] || [ "$new_gw_state" != "$NEW_TM_RUNTIME/gateway-state" ]; then
    echo "ERROR: Transfermarkt mount mismatch after deploy (logs=$new_sched_logs, sched_gw=$new_sched_gw, gw=$new_gw_state)" >&2
    exit 1
  fi
  if [ "$pids_sched" != "4096" ] || [ "$pids_gw" != "4096" ]; then
    echo "ERROR: Transfermarkt PidsLimit mismatch after deploy (sched=$pids_sched, gw=$pids_gw)" >&2
    exit 1
  fi

  mkdir -p "$LIBEXEC_DIR/transfermarkt"
  atomic_install "$REPO/deploy/transfermarkt/auto_deliver.sh" "$LIBEXEC_DIR/transfermarkt/auto_deliver.sh" 0755
  atomic_install "$REPO/deploy/transfermarkt/rotate_state.sh" "$LIBEXEC_DIR/transfermarkt/rotate_state.sh" 0755
  atomic_install "$REPO/deploy/transfermarkt/safe_auto_deliver_guard.py" "$LIBEXEC_DIR/transfermarkt/safe_auto_deliver_guard.py" 0755
  atomic_install "$REPO/deploy/transfermarkt/env.sh" "$LIBEXEC_DIR/transfermarkt/env.sh" 0644

  sync_watchdog_and_logrotate "$bk"
  TM_ROLLBACK_ARMED=0
  trap - EXIT
  echo "TRANSFERMARKT_RELEASE_ROOT=$new_release"
  echo "TRANSFERMARKT_RUNTIME_DIR=$NEW_TM_RUNTIME"
  echo "APPLY_TRANSFERMARKT_RESULT=OK"
}

cleanup_legacy_mode() {
  local sched_logs sched_gw gw_state c_repo c_state all_ids rc inspect_out bad_mounts ts bk d
  for marker in \
    "$LEGACY_TM_RUNTIME/auto-deliver/transfermarkt-inflight" \
    "$NEW_TM_RUNTIME/auto-deliver/transfermarkt-inflight"; do
    if [ -e "$marker" ]; then
      echo "ERROR: refusing cleanup — inflight marker exists: $marker" >&2
      exit 1
    fi
  done

  sched_logs=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/logs)
  sched_gw=$(read_container_mount "$TM_SCHEDULER" /opt/airflow/gateway-state)
  gw_state=$(read_container_mount "$TM_GW" /opt/airflow/logs/proxy_filter)
  c_repo=$(read_container_mount "$CLUBELO_GW_CONTAINER" /opt/clubelo-repo)
  c_state=$(read_container_mount "$CLUBELO_GW_CONTAINER" /var/lib/clubelo-gw)
  if [ "$sched_logs" != "$NEW_TM_RUNTIME/logs" ] || [ "$sched_gw" != "$NEW_TM_RUNTIME/gateway-state" ] || [ "$gw_state" != "$NEW_TM_RUNTIME/gateway-state" ]; then
    echo "ERROR: refusing cleanup — Transfermarkt mounts not on $NEW_TM_RUNTIME" >&2
    exit 1
  fi
  case "$c_repo" in
    "$NEW_CLUBELO_RELEASES"/*) ;;
    *) echo "ERROR: refusing cleanup — ClubElo /opt/clubelo-repo mount not on $NEW_CLUBELO_RELEASES (got ${c_repo:-empty})" >&2; exit 1 ;;
  esac
  if [ "$c_state" != "$NEW_CLUBELO_GW_STATE" ]; then
    echo "ERROR: refusing cleanup — ClubElo /var/lib/clubelo-gw mount not on $NEW_CLUBELO_GW_STATE (got ${c_state:-empty})" >&2
    exit 1
  fi

  if [ ! -r "$TM_ENV_FILE" ]; then
    echo "ERROR: refusing cleanup — unreadable $TM_ENV_FILE" >&2
    exit 1
  fi
  if grep -qF "$LEGACY_TM_RUNTIME" "$TM_ENV_FILE"; then
    echo "ERROR: refusing cleanup — $TM_ENV_FILE still references $LEGACY_TM_RUNTIME" >&2
    exit 1
  fi
  if [ ! -r "$CLUBELO_GW_ENV" ]; then
    echo "ERROR: refusing cleanup — unreadable $CLUBELO_GW_ENV" >&2
    exit 1
  fi
  if grep -qF "$LEGACY_CLUBELO_RUNTIME" "$CLUBELO_GW_ENV"; then
    echo "ERROR: refusing cleanup — $CLUBELO_GW_ENV still references $LEGACY_CLUBELO_RUNTIME" >&2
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
    inspect_out=$(docker inspect --format '{{.Name}} {{range .Mounts}}{{.Source}} {{end}}' $all_ids 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ]; then
      echo "ERROR: refusing cleanup — docker inspect failed (rc=$rc)" >&2
      exit 1
    fi
    set +e
    bad_mounts=$(printf '%s\n' "$inspect_out" | grep -F -e "$LEGACY_TM_RUNTIME" -e "$LEGACY_CLUBELO_RUNTIME")
    rc=$?
    set -e
    if [ "$rc" -eq 0 ] && [ -n "$bad_mounts" ]; then
      echo "ERROR: refusing cleanup — container(s) still mount legacy paths: $bad_mounts" >&2
      exit 1
    elif [ "$rc" -ne 1 ]; then
      echo "ERROR: refusing cleanup — grep failed while checking legacy mounts (rc=$rc)" >&2
      exit 1
    fi
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2b-legacy-$ts"
  mkdir -p "$bk"
  # Archive non-secret files only (never copy env or proxy-pool JSON files into /var/lib/dpf).
  for d in "$LEGACY_CLUBELO_RUNTIME"/backup-*; do
    if [ -d "$d" ]; then
      (
        cd "$LEGACY_CLUBELO_RUNTIME"
        tar --exclude='*.env*' --exclude='*proxy-pool*' --exclude='*.key' --exclude='*.pem' --exclude='*.token' \
          -cf - "$(basename "$d")"
      ) | tar -xf - -C "$bk"
    fi
  done
  [ -d "$LEGACY_TM_RUNTIME/auto-deliver" ] && cp -a "$LEGACY_TM_RUNTIME/auto-deliver" "$bk/tm-auto-deliver"
  [ -f "$LEGACY_TM_RUNTIME/deploy.log" ] && cp -a "$LEGACY_TM_RUNTIME/deploy.log" "$bk/tm-deploy.log"

  for path in "$LEGACY_TM_RUNTIME" "$LEGACY_CLUBELO_RUNTIME"; do
    if [ -e "$path" ]; then
      rm -rf "$path"
      echo "REMOVED_LEGACY_PATH=$path"
    fi
  done
  echo "LEGACY_BACKUP_DIR=$bk"
  echo "CLEANUP_LEGACY_RESULT=OK"
}

rollback_mode() {
  local bk="$1" env_bak
  if [ -z "$bk" ] || [ ! -d "$bk" ]; then
    echo "ERROR: rollback requires an existing BACKUP_DIR" >&2
    exit 2
  fi
  [ -f "$bk/status_page.py.before" ] && atomic_install "$bk/status_page.py.before" "$WATCHDOG_DIR/status_page.py" 0755
  [ -f "$bk/dpf-watchdog-varlib.before" ] && atomic_install "$bk/dpf-watchdog-varlib.before" "$LOGROTATE_FILE" 0644
  if [ -f "$bk/clubelo_env_backup_path.txt" ]; then
    env_bak=$(cat "$bk/clubelo_env_backup_path.txt")
    if [ -f "$env_bak" ]; then
      cp -p "$env_bak" "$CLUBELO_GW_ENV"
      chmod 0600 "$CLUBELO_GW_ENV"
      echo "RESTORED_CLUBELO_ENV=OK"
    else
      echo "ERROR: missing recorded ClubElo env backup: $env_bak" >&2
      exit 1
    fi
  fi
  if [ -f "$bk/tm_env_backup_path.txt" ]; then
    env_bak=$(cat "$bk/tm_env_backup_path.txt")
    if [ -f "$env_bak" ]; then
      cp -p "$env_bak" "$TM_ENV_FILE"
      chmod 0600 "$TM_ENV_FILE"
      echo "RESTORED_TM_ENV=OK"
    else
      echo "ERROR: missing recorded Transfermarkt env backup: $env_bak" >&2
      exit 1
    fi
  fi
  echo "NOTE: if containers still mount new paths, recreate clubelo-gw via docker compose -p clubelo-gw and/or run old release deploy.sh for Transfermarkt"
  echo "ROLLBACK_RESULT=OK"
}

case "$MODE" in
  --check) check_mode ;;
  --apply-clubelo-gw) apply_clubelo_gw_mode ;;
  --apply-transfermarkt) apply_transfermarkt_mode ;;
  --apply-all) apply_clubelo_gw_mode; apply_transfermarkt_mode ;;
  --cleanup-legacy) cleanup_legacy_mode ;;
  --rollback) rollback_mode "$ROLLBACK_DIR" ;;
  *)
    echo "Usage: $0 [--check | --apply-clubelo-gw | --apply-transfermarkt | --apply-all | --cleanup-legacy | --rollback <BACKUP_DIR>]" >&2
    exit 2
    ;;
esac
