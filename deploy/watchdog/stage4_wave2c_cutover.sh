#!/usr/bin/env bash
# Stage 4 Wave 2c cutover (#2882):
#   Migrate SofaScore durable runtime (/root/sofascore-runtime) and FotMob remaining
#   /root directories (/root/dpf-fotmob-930-runtime, /root/fotmob-runtime,
#   /root/fotmob_history_backfill) into the 3-layer layout (/opt/, /var/lib/dpf/,
#   /etc/data-platform/, /usr/local/libexec/) and apply compose pids: 4096 limits.
# Modes:
#   --check                      Read-only inspection (default)
#   --apply-sofascore            Fail-closed migration of SofaScore runtime + pids: 4096
#   --apply-sofascore-bg         Run --apply-sofascore in detached systemd-run transient unit
#   --cleanup-sofascore-legacy   Fail-closed removal of /root/sofascore-runtime
#   --apply-fotmob               Fail-closed migration of FotMob runtime/worktree + pids: 4096
#   --cleanup-fotmob-legacy      Fail-closed removal of legacy FotMob /root dirs
#   --rollback <BACKUP_DIR>      Restore backed-up watchdog scripts, logrotate, crontab, and env files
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

# SofaScore paths
LEGACY_SS_RUNTIME="${LEGACY_SS_RUNTIME:-/root/sofascore-runtime}"
NEW_SS_RUNTIME="${NEW_SS_RUNTIME:-$VARLIB_DPF/sofascore}"
SS_RELEASES_DIR="${SS_RELEASES_DIR:-/opt/sofascore/releases}"
SS_ENV_FILE="${SS_ENV_FILE:-$ETC_DPF/sofascore.env}"
NEW_SS_PROXY_POOL_FILE="${NEW_SS_PROXY_POOL_FILE:-$ETC_DPF/sofascore-proxys.txt}"
NEW_SS_FALLBACK_PROXY_FILE="${NEW_SS_FALLBACK_PROXY_FILE:-$ETC_DPF/sofascore-decodo-fallback.txt}"
NEW_SS_TG_ENV="${NEW_SS_TG_ENV:-$ETC_DPF/sofascore-telegram.env}"
SS_SCHEDULER="${SS_SCHEDULER:-sofascore-airflow-scheduler}"
SS_METADB="${SS_METADB:-sofascore-airflow-metadb}"
SS_GW_MAIN="${SS_GW_MAIN:-sofascore_gw_951}"
SS_GW_HIST="${SS_GW_HIST:-sofascore_gw_history}"
SS_GW_PLAYERS="${SS_GW_PLAYERS:-sofascore_gw_players}"
SOFASCORE_CUTOVER_DRAIN_WAIT="${SOFASCORE_CUTOVER_DRAIN_WAIT:-7200}"
SOFASCORE_METADB_TIMEOUT="${SOFASCORE_METADB_TIMEOUT:-30}"
SOFASCORE_DRAIN_SLEEP="${SOFASCORE_DRAIN_SLEEP:-30}"
SOFASCORE_BG_UNIT="${SOFASCORE_BG_UNIT:-dpf-wave2c-sofascore}"
SOFASCORE_BG_LOG="${SOFASCORE_BG_LOG:-$VARLIB_DPF/watchdog/stage4_wave2c_sofascore.log}"
SS_WATCHDOG_UNITS=(
  sofascore-gw-lease-watchdog.service
  sofascore-gw-lease-watchdog-history.service
  sofascore-gw-lease-watchdog-players.service
)
SS_DAGS=(
  dag_refresh_sofascore_all_mens
  dag_backfill_sofascore_all_mens
  dag_players_sofascore_all_mens
  dag_heatmaps_sofascore_all_mens
  dag_sofascore_manifest_maintenance
  dag_sofascore_schedule_maintenance
)

# FotMob paths
LEGACY_FM_WORKTREE="${LEGACY_FM_WORKTREE:-/root/dpf-fotmob-930-runtime}"
NEW_FM_WORKTREE="${NEW_FM_WORKTREE:-/opt/fotmob/b6-runtime}"
LEGACY_FM_RUNTIME="${LEGACY_FM_RUNTIME:-/root/fotmob-runtime}"
NEW_FM_RUNTIME="${NEW_FM_RUNTIME:-$VARLIB_DPF/fotmob}"
NEW_FM_IGNORE_FILE="${NEW_FM_IGNORE_FILE:-$NEW_FM_RUNTIME/airflowignore-fotmob.v2}"
LEGACY_FM_CAMPAIGN="${LEGACY_FM_CAMPAIGN:-/root/fotmob_history_backfill}"
NEW_FM_CAMPAIGN="${NEW_FM_CAMPAIGN:-$NEW_FM_RUNTIME/history-backfill}"
FM_ENV_FILE="${FM_ENV_FILE:-$ETC_DPF/fotmob.env}"
FM_SCHEDULER="${FM_SCHEDULER:-fotmob-airflow-scheduler}"
FM_METADB="${FM_METADB:-fotmob-airflow-metadb}"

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

read_env_key() {
  local file="$1" key="$2"
  python3 - "$file" "$key" <<'PY'
import sys

path, key = sys.argv[1], sys.argv[2]
prefix = key + "="
value = ""
try:
    with open(path, "r", encoding="utf-8") as fh:
        for raw in fh:
            line = raw.rstrip("\r\n")
            if line.startswith(prefix):
                val = line[len(prefix):]
                if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
                    val = val[1:-1]
                value = val
except OSError:
    pass
sys.stdout.write(value)
PY
}

rewrite_env_comments_prefix() {
  local file="$1" old_prefix="$2" new_prefix="$3"
  python3 - "$file" "$old_prefix" "$new_prefix" <<'PY'
import os
import stat
import sys
import tempfile

path, old_p, new_p = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path, "r", encoding="utf-8") as fh:
    lines = fh.read().splitlines(keepends=True)
changed = False
out = []
for line in lines:
    if line.lstrip().startswith("#") and old_p in line:
        out.append(line.replace(old_p, new_p))
        changed = True
    else:
        out.append(line)
if not changed:
    sys.exit(0)
dir_name = os.path.dirname(os.path.abspath(path))
fd, tmp = tempfile.mkstemp(prefix=".envcmt-", dir=dir_name)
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

env_active_references() {
  local file="$1"
  shift
  local active rc=0
  active=$(grep -Ev '^[[:space:]]*(#|$)' "$file") || rc=$?
  if [ "$rc" -eq 1 ]; then
    return 1
  elif [ "$rc" -ne 0 ]; then
    echo "ERROR: failed scanning $file (grep rc=$rc)" >&2
    return 2
  fi
  local -a args=()
  local pat
  for pat in "$@"; do
    args+=(-e "$pat")
  done
  rc=0
  grep -F "${args[@]}" <<< "$active" >/dev/null || rc=$?
  return "$rc"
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

check_all_containers_no_legacy_mounts() {
  local all_ids rc inspect_out bad_mounts
  local -a grep_args=()
  local pat
  for pat in "$@"; do
    grep_args+=(-e "$pat")
  done
  set +e
  all_ids=$(docker ps -a -q 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing cleanup — docker ps failed (rc=$rc)" >&2
    exit 1
  fi
  if [ -z "$all_ids" ]; then
    return 0
  fi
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
  bad_mounts=$(printf '%s\n' "$inspect_out" | grep -F "${grep_args[@]}")
  rc=$?
  set -e
  if [ "$rc" -eq 0 ] && [ -n "$bad_mounts" ]; then
    echo "ERROR: refusing cleanup — container(s) still mount legacy paths: $bad_mounts" >&2
    exit 1
  elif [ "$rc" -ne 1 ]; then
    echo "ERROR: refusing cleanup — grep failed while checking legacy mounts (rc=$rc)" >&2
    exit 1
  fi
}

sync_watchdog_and_logrotate() {
  local bk="$1"
  local f
  for f in status_page.py fotmob_backup.sh fotmob_red_wave_watch.py worktree_janitor.py; do
    if [ -f "$WATCHDOG_DIR/$f" ]; then
      cp -a "$WATCHDOG_DIR/$f" "$bk/$f.before"
    fi
    if [ -f "$REPO/deploy/watchdog/$f" ]; then
      atomic_install "$REPO/deploy/watchdog/$f" "$WATCHDOG_DIR/$f" 0755
    fi
  done
  [ -f "$LOGROTATE_FILE" ] && cp -a "$LOGROTATE_FILE" "$bk/dpf-watchdog-varlib.before"
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644
  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
}

ss_psql() {
  timeout -k 5 "$SOFASCORE_METADB_TIMEOUT" docker exec "$SS_METADB" psql -U airflow -d airflow -At -c "$1"
}

query_sofascore_busy() {
  local out rc
  set +e
  out=$(ss_psql "SELECT (SELECT count(*) FROM dag_run WHERE state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE state IN ('queued','running','restarting'));" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$out" =~ ^[0-9]+$ ]]; then
    echo "err"
    return 1
  fi
  echo "$out"
}

query_fotmob_busy() {
  local out rc
  set +e
  out=$(docker exec "$FM_METADB" psql -U airflow -d airflow -At -c "SELECT (SELECT count(*) FROM dag_run WHERE state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE state IN ('queued','running','restarting'));" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$out" =~ ^[0-9]+$ ]]; then
    echo "err"
    return 1
  fi
  echo "$out"
}

sync_tree_live() {
  local src="$1" dst="$2" mode="$3"
  python3 - "$src" "$dst" "$mode" <<'PY'
import os
import re
import shutil
import stat
import sys

src_root, dst_root, mode = sys.argv[1], sys.argv[2], sys.argv[3]
if mode not in {"skip_existing", "update_changed", "update_and_prune"}:
    raise SystemExit(f"ERROR: invalid sync_tree_live mode: {mode}")

pid = os.getpid()
seq = 0
_TRANSIENT_RE = re.compile(r"\.tmp(?:[-._0-9]|$)")


def is_transient(name: str) -> bool:
    return bool(_TRANSIENT_RE.search(name)) or name.endswith("~") or name.startswith(".w2csync-")


def safe_chown(path: str, uid: int, gid: int, *, follow_symlinks: bool = True) -> None:
    try:
        os.chown(path, uid, gid, follow_symlinks=follow_symlinks)
    except OSError:
        pass


def copy_file_atomic(src_path: str, dst_path: str) -> None:
    global seq
    seq += 1
    parent = os.path.dirname(dst_path)
    tmp_path = os.path.join(parent, f".w2csync-{pid}-{seq}")
    try:
        with open(src_path, "rb") as rf, open(tmp_path, "wb") as wf:
            shutil.copyfileobj(rf, wf, length=1024 * 1024)
            rf_st = os.fstat(rf.fileno())
        safe_chown(tmp_path, rf_st.st_uid, rf_st.st_gid)
        os.chmod(tmp_path, stat.S_IMODE(rf_st.st_mode))
        os.utime(tmp_path, ns=(rf_st.st_atime_ns, rf_st.st_mtime_ns))
        os.replace(tmp_path, dst_path)
    except FileNotFoundError:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def sync_dir(src_dir: str, dst_dir: str) -> None:
    os.makedirs(dst_dir, exist_ok=True)
    try:
        src_dir_st = os.lstat(src_dir)
    except FileNotFoundError:
        return
    try:
        entries = list(os.scandir(src_dir))
    except FileNotFoundError:
        return

    seen: set[str] = set()
    for entry in entries:
        name = entry.name
        if is_transient(name):
            continue
        src_path = os.path.join(src_dir, name)
        dst_path = os.path.join(dst_dir, name)
        try:
            st = os.lstat(src_path)
        except FileNotFoundError:
            continue

        if stat.S_ISDIR(st.st_mode):
            seen.add(name)
            sync_dir(src_path, dst_path)
        elif stat.S_ISLNK(st.st_mode):
            seen.add(name)
            try:
                target = os.readlink(src_path)
            except FileNotFoundError:
                continue
            try:
                dst_st = os.lstat(dst_path)
                if mode == "skip_existing":
                    continue
                if stat.S_ISLNK(dst_st.st_mode) and os.readlink(dst_path) == target:
                    continue
                if stat.S_ISDIR(dst_st.st_mode):
                    shutil.rmtree(dst_path)
                else:
                    os.unlink(dst_path)
            except FileNotFoundError:
                pass
            global seq
            seq += 1
            tmp_link = os.path.join(dst_dir, f".w2csync-{pid}-{seq}")
            try:
                os.symlink(target, tmp_link)
                safe_chown(tmp_link, st.st_uid, st.st_gid, follow_symlinks=False)
                os.replace(tmp_link, dst_path)
            except BaseException:
                try:
                    os.unlink(tmp_link)
                except OSError:
                    pass
                raise
        elif stat.S_ISREG(st.st_mode):
            seen.add(name)
            need_copy = True
            try:
                dst_st = os.lstat(dst_path)
                if mode == "skip_existing":
                    need_copy = False
                elif stat.S_ISREG(dst_st.st_mode) and (
                    dst_st.st_size == st.st_size and dst_st.st_mtime_ns == st.st_mtime_ns
                ):
                    need_copy = False
                elif stat.S_ISDIR(dst_st.st_mode):
                    shutil.rmtree(dst_path)
            except FileNotFoundError:
                pass
            if need_copy:
                copy_file_atomic(src_path, dst_path)

    if mode == "update_and_prune":
        for dst_entry in list(os.scandir(dst_dir)):
            dname = dst_entry.name
            if is_transient(dname) or (dname not in seen and not dname.endswith(".lock")):
                dpath = os.path.join(dst_dir, dname)
                try:
                    dst_st = os.lstat(dpath)
                    if stat.S_ISDIR(dst_st.st_mode) and not stat.S_ISLNK(dst_st.st_mode):
                        shutil.rmtree(dpath)
                    else:
                        os.unlink(dpath)
                except FileNotFoundError:
                    pass

    try:
        os.chmod(dst_dir, stat.S_IMODE(src_dir_st.st_mode))
    except OSError:
        pass
    safe_chown(dst_dir, src_dir_st.st_uid, src_dir_st.st_gid)


sync_dir(src_root, dst_root)
PY
}

check_sofascore_window_open() {
  local hhmm="${NOW_UTC_HHMM:-$(date -u +%H%M)}" daily_paused
  if [[ ! "$hhmm" =~ ^[0-9]{4}$ ]]; then
    echo "ERROR: invalid NOW_UTC_HHMM=$hhmm" >&2
    exit 2
  fi
  if [ "$((10#$hhmm))" -ge 1355 ] && [ "$((10#$hhmm))" -le 1535 ]; then
    daily_paused=$(ss_psql "SELECT is_paused FROM dag WHERE dag_id='dag_ingest_sofascore';" 2>/dev/null || true)
    if [ "$daily_paused" != "t" ]; then
      echo "ERROR: refusing SofaScore cutover inside daily window 13:55-15:35 UTC (now=$hhmm UTC, dag_ingest_sofascore is_paused=${daily_paused:-unknown})" >&2
      exit 1
    fi
    echo "[$(date -u +%FT%TZ)] daily window check: dag_ingest_sofascore is paused (t), proceeding"
  fi
}

check_mode() {
  local ss_busy fm_busy unit
  echo "=== Stage 4 Wave 2c check (read-only) ==="
  echo "REPO=$REPO HEAD=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo missing)"
  echo "SS_SCHED_ALLMEN_MOUNT=$(read_container_mount "$SS_SCHEDULER" /opt/airflow/runtime/sofascore/all-men)"
  echo "SS_SCHED_ARTIFACT_MOUNT=$(read_container_mount "$SS_SCHEDULER" /opt/airflow/runtime/sofascore/proxy_budget_canary.json)"
  echo "SS_SCHED_VENV_MOUNT=$(read_container_mount "$SS_SCHEDULER" /opt/legacy-scraper-venv)"
  echo "SS_SCHED_PROXY_MOUNT=$(read_container_mount "$SS_SCHEDULER" /opt/airflow/proxys.txt)"
  echo "SS_SCHED_PIDS_LIMIT=$(read_container_pids "$SS_SCHEDULER")"
  echo "SS_GW_MAIN_STATE_MOUNT=$(read_container_mount "$SS_GW_MAIN" /opt/airflow/logs/sofascore_proxy_filter)"
  echo "SS_GW_MAIN_PIDS_LIMIT=$(read_container_pids "$SS_GW_MAIN")"
  echo "SS_GW_HIST_STATE_MOUNT=$(read_container_mount "$SS_GW_HIST" /opt/airflow/logs/sofascore_proxy_filter)"
  echo "SS_GW_HIST_PIDS_LIMIT=$(read_container_pids "$SS_GW_HIST")"
  echo "SS_GW_PLAYERS_STATE_MOUNT=$(read_container_mount "$SS_GW_PLAYERS" /opt/airflow/logs/sofascore_proxy_filter)"
  echo "SS_GW_PLAYERS_PIDS_LIMIT=$(read_container_pids "$SS_GW_PLAYERS")"
  echo "SS_RELEASES_CURRENT=$(readlink "$SS_RELEASES_DIR/current" 2>/dev/null || echo absent)"
  echo "LEGACY_SS_RUNTIME=$([ -d "$LEGACY_SS_RUNTIME" ] && echo present || echo absent)"
  echo "NEW_SS_RUNTIME=$([ -d "$NEW_SS_RUNTIME" ] && echo present || echo absent)"
  echo "SS_ENV_FILE=$(file_status "$SS_ENV_FILE")"
  echo "NEW_SS_PROXY_POOL_FILE=$(file_status "$NEW_SS_PROXY_POOL_FILE")"
  echo "NEW_SS_FALLBACK_PROXY_FILE=$(file_status "$NEW_SS_FALLBACK_PROXY_FILE")"
  echo "NEW_SS_TG_ENV=$(file_status "$NEW_SS_TG_ENV")"
  echo "SS_OFF_LEGACY=$([ -e "$LEGACY_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.off" ] && echo present || echo absent)"
  echo "SS_OFF_NEW=$([ -e "$NEW_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.off" ] && echo present || echo absent)"
  echo "SS_INFLIGHT_LEGACY=$([ -e "$LEGACY_SS_RUNTIME/auto-deliver/sofascore-inflight" ] && echo present || echo absent)"
  echo "SS_INFLIGHT_NEW=$([ -e "$NEW_SS_RUNTIME/auto-deliver/sofascore-inflight" ] && echo present || echo absent)"
  ss_busy=$(query_sofascore_busy || true)
  echo "SS_ACTIVE_RUNS_AND_TASKS=$ss_busy"
  for unit in "${SS_WATCHDOG_UNITS[@]}"; do
    echo "SYSTEMD_${unit}=$(systemctl is-active "$unit" 2>/dev/null || echo unknown)"
  done

  echo "FM_SCHED_DAGS_MOUNT=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags)"
  echo "FM_SCHED_LOGS_MOUNT=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/logs)"
  echo "FM_SCHED_IGNORE_MOUNT=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags/.airflowignore)"
  echo "FM_SCHED_PIDS_LIMIT=$(read_container_pids "$FM_SCHEDULER")"
  echo "LEGACY_FM_WORKTREE=$([ -d "$LEGACY_FM_WORKTREE" ] && echo present || echo absent)"
  echo "NEW_FM_WORKTREE=$([ -d "$NEW_FM_WORKTREE" ] && echo present || echo absent)"
  echo "LEGACY_FM_RUNTIME=$([ -d "$LEGACY_FM_RUNTIME" ] && echo present || echo absent)"
  echo "NEW_FM_IGNORE_FILE=$(file_status "$NEW_FM_IGNORE_FILE")"
  echo "LEGACY_FM_CAMPAIGN=$([ -d "$LEGACY_FM_CAMPAIGN" ] && echo present || echo absent)"
  echo "NEW_FM_CAMPAIGN=$([ -d "$NEW_FM_CAMPAIGN" ] && echo present || echo absent)"
  echo "FM_ENV_FILE=$(file_status "$FM_ENV_FILE")"
  echo "FM_INFLIGHT=$([ -e "$STATE_DIR/fotmob-b6-inflight" ] && echo present || echo absent)"
  fm_busy=$(query_fotmob_busy || true)
  echo "FM_ACTIVE_RUNS_AND_TASKS=$fm_busy"
  echo "LOGROTATE_HAS_SS=$(grep -qs "$NEW_SS_RUNTIME/all-men/deploy.log" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "LOGROTATE_HAS_FM=$(grep -qs "$NEW_FM_CAMPAIGN/logs/" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "CHECK_RESULT=OK"
}

restore_ss_pauses_from_tsv() {
  local tsv="$1" dag paused
  [ -f "$tsv" ] || return 0
  while IFS=$'\t' read -r dag paused; do
    [ -n "$dag" ] || continue
    if [ "$paused" = "f" ]; then
      docker exec "$SS_SCHEDULER" airflow dags unpause "$dag" >/dev/null 2>&1 || true
    elif [ "$paused" = "t" ]; then
      docker exec "$SS_SCHEDULER" airflow dags pause "$dag" >/dev/null 2>&1 || true
    fi
  done < "$tsv"
}

drain_sofascore_for_cutover() {
  local bk="$1" release_for_breaker="$2" refresh_slots="$3" hist_slots="$4" players_slots="$5"
  local dag paused deadline tries hist_run="" row parked active_players breaker_calls=0 breaker_max=3
  local hist_dag="dag_backfill_sofascore_all_mens"
  local players_dag="dag_players_sofascore_all_mens"
  local refresh_dag="dag_refresh_sofascore_all_mens"
  local maint_dag="dag_sofascore_manifest_maintenance"
  local compact_dag="dag_sofascore_schedule_maintenance"
  local heatmaps_dag="dag_heatmaps_sofascore_all_mens"
  local daily_dag="dag_ingest_sofascore"

  : > "$bk/sofascore_pre_pauses.tsv"
  for dag in "${SS_DAGS[@]}"; do
    paused=$(ss_psql "SELECT is_paused FROM dag WHERE dag_id='$dag';" 2>/dev/null || true)
    if [ "$paused" = "t" ] || [ "$paused" = "f" ]; then
      printf '%s\t%s\n' "$dag" "$paused" >> "$bk/sofascore_pre_pauses.tsv"
    else
      echo "ERROR: refusing SofaScore drain — cannot read is_paused for $dag (got=${paused:-empty})" >&2
      exit 1
    fi
  done

  SS_POOL_DRAINED=1
  docker exec "$SS_SCHEDULER" airflow pools set sofascore_history_pool 0 'SofaScore history lane (drained for Wave 2c)' >/dev/null
  docker exec "$SS_SCHEDULER" airflow pools set sofascore_players_pool 0 'SofaScore players lane (drained for Wave 2c)' >/dev/null
  for dag in "$refresh_dag" "$maint_dag" "$compact_dag" "$heatmaps_dag"; do
    paused=$(awk -F'\t' -v d="$dag" '$1==d{print $2}' "$bk/sofascore_pre_pauses.tsv")
    if [ "$paused" = "f" ]; then
      docker exec "$SS_SCHEDULER" airflow dags pause "$dag" >/dev/null
    fi
  done

  local players_paused_by_cutover=0
  local players_was_paused
  players_was_paused=$(awk -F'\t' -v d="$players_dag" '$1==d{print $2}' "$bk/sofascore_pre_pauses.tsv")
  if [ "$players_was_paused" = "f" ]; then
    active_players=$(ss_psql "SELECT count(*) FROM dag_run WHERE dag_id='$players_dag' AND state IN ('queued','running');" 2>/dev/null || echo err)
    if [ "$active_players" = "0" ]; then
      docker exec "$SS_SCHEDULER" airflow dags pause "$players_dag" >/dev/null
      players_paused_by_cutover=1
    fi
  fi

  deadline=$(( $(date -u +%s) + SOFASCORE_CUTOVER_DRAIN_WAIT ))
  tries=$(( SOFASCORE_CUTOVER_DRAIN_WAIT / (SOFASCORE_DRAIN_SLEEP > 0 ? SOFASCORE_DRAIN_SLEEP : 1) + 2 ))
  while :; do
    if [ -z "$hist_run" ]; then
      row=$(ss_psql "SELECT coalesce((SELECT dr.run_id FROM dag_run dr JOIN task_instance ti ON ti.dag_id=dr.dag_id AND ti.run_id=dr.run_id WHERE dr.dag_id='$hist_dag' AND ti.task_id='run_historical_scope' AND ti.map_index>=0 AND dr.state IN ('queued','running') AND (ti.state IN ('queued','running','restarting','up_for_retry','success','failed','upstream_failed') OR (ti.state='scheduled' AND ti.try_number>1)) ORDER BY dr.start_date NULLS LAST LIMIT 1),'-');" 2>/dev/null || true)
      if [ -n "$row" ] && [ "$row" != "-" ]; then
        hist_run="$row"
        echo "[$(date -u +%FT%TZ)] drain tracking history run: $hist_run"
      fi
    fi

    row=$(ss_psql "SELECT (SELECT count(*) FROM dag_run WHERE dag_id IN ('$daily_dag','$players_dag') AND state IN ('queued','running')), (SELECT count(*) FROM task_instance WHERE dag_id IN ('$daily_dag','$refresh_dag','$maint_dag','$compact_dag','$players_dag','$heatmaps_dag') AND state IN ('queued','running','restarting')), (SELECT count(*) FROM dag_run WHERE dag_id='$hist_dag' AND run_id='$hist_run' AND state IN ('queued','running')), (SELECT count(*) FROM task_instance WHERE dag_id='$hist_dag' AND state IN ('queued','running','restarting')), (SELECT count(*) FROM task_instance WHERE dag_id='$hist_dag' AND run_id='$hist_run' AND task_id='run_historical_scope' AND map_index>=0 AND pool='sofascore_history_pool' AND state IN ('scheduled','up_for_retry')), (SELECT count(*) FROM task_instance ti JOIN dag_run dr ON ti.dag_id=dr.dag_id AND ti.run_id=dr.run_id WHERE ti.dag_id='$players_dag' AND dr.state IN ('queued','running') AND ti.pool='sofascore_players_pool' AND ti.state IN ('scheduled','up_for_retry'));" 2>/dev/null || true)
    if [ "$players_was_paused" = "f" ] && [ "$players_paused_by_cutover" -eq 0 ] && [ -n "$row" ]; then
      local p_runs
      p_runs=$(printf '%s' "$row" | cut -d'|' -f1)
      if [ "$p_runs" = "0" ]; then
        docker exec "$SS_SCHEDULER" airflow dags pause "$players_dag" >/dev/null
        players_paused_by_cutover=1
      fi
    fi
    if [ "${row:-x}" = "0|0|0|0|0|0" ]; then
      break
    fi
    parked=$(printf '%s' "$row" | cut -d'|' -f5)
    case "$parked" in ''|*[!0-9]*) parked=0 ;; esac
    if [ "$parked" -gt 0 ] && [ -n "$hist_run" ] && [ "$breaker_calls" -lt "$breaker_max" ] && [ -f "$release_for_breaker/deploy/sofascore/drain_breaker.py" ]; then
      breaker_calls=$(( breaker_calls + 1 ))
      echo "[$(date -u +%FT%TZ)] breaking parked retry in $hist_run ($breaker_calls/$breaker_max)"
      timeout -k 5 60 docker exec -i "$SS_SCHEDULER" python - \
        "$hist_dag" "$hist_run" sofascore_history_pool "wave2c-breaker-$$-$breaker_calls" \
        < "$release_for_breaker/deploy/sofascore/drain_breaker.py" || breaker_calls="$breaker_max"
    fi
    tries=$(( tries - 1 ))
    if [ "$tries" -le 0 ] || [ "$(date -u +%s)" -ge "$deadline" ]; then
      echo "ERROR: SofaScore drain timed out after ${SOFASCORE_CUTOVER_DRAIN_WAIT}s (last=$row)" >&2
      exit 1
    fi
    if [ "$SOFASCORE_DRAIN_SLEEP" -gt 0 ]; then
      sleep "$SOFASCORE_DRAIN_SLEEP"
    fi
  done

  docker exec "$SS_SCHEDULER" airflow dags pause "$hist_dag" >/dev/null
  timeout -k 5 60 docker exec "$SS_SCHEDULER" python -c 'import sys; from airflow.models import DagRun; from airflow.utils.state import DagRunState; from airflow import settings; s = settings.Session(); print("closed stale dag_run", [(r.dag_id, r.run_id, r.set_state(DagRunState.FAILED))[:2] for r in s.query(DagRun).filter(DagRun.dag_id == sys.argv[1], DagRun.state.in_(["queued", "running"])).all()]); s.commit(); s.close()' "$hist_dag" >/dev/null || true

  # Wait briefly for any in-flight tasks/runs to finish closing
  local final_busy
  for _ in $(seq 1 12); do
    final_busy=$(query_sofascore_busy || true)
    [ "$final_busy" = "0" ] && return 0
    if [ "$SOFASCORE_DRAIN_SLEEP" -gt 0 ]; then
      sleep 5
    fi
  done
  echo "ERROR: SofaScore still busy ($final_busy) after drain" >&2
  exit 1
}

apply_sofascore_mode() {
  local old_release old_artifact cur_artifact_rel master_sha sha8 new_release ts bk env_bak
  local src_pool src_fallback src_tg src_lock_legacy src_auto_lock_legacy src_auto_lock_new
  local refresh_slots hist_slots players_slots busy ss_sched_allmen ss_gw_main_st ss_gw_hist_st ss_gw_players_st
  local pids_s pids_m pids_h pids_p ss_evidence ss_deploy_lock unit

  check_repo_clean
  check_sofascore_window_open
  if [ ! -r "$SS_ENV_FILE" ]; then
    echo "ERROR: refusing SofaScore cutover — unreadable $SS_ENV_FILE" >&2
    exit 1
  fi
  for rel in \
    deploy/sofascore/airflow.compose.yaml \
    deploy/sofascore/gateway.compose.yaml \
    deploy/sofascore/auto_deliver.sh \
    deploy/sofascore/env.sh \
    deploy/sofascore/run_from_release.sh \
    deploy/watchdog/status_page.py; do
    if [ ! -f "$REPO/$rel" ]; then
      echo "ERROR: missing required file $REPO/$rel" >&2
      exit 1
    fi
  done

  old_release=$(read_env_key "$SS_ENV_FILE" SOFASCORE_RELEASE_ROOT)
  old_artifact=$(read_env_key "$SS_ENV_FILE" SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST)
  if [ -z "$old_release" ] || [ ! -d "$old_release" ]; then
    echo "ERROR: refusing SofaScore cutover — SOFASCORE_RELEASE_ROOT missing (${old_release:-empty})" >&2
    exit 1
  fi
  if [ -z "$old_artifact" ] || [ ! -f "$old_artifact" ]; then
    echo "ERROR: refusing SofaScore cutover — SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST missing (${old_artifact:-empty})" >&2
    exit 1
  fi

  for marker in \
    "$LEGACY_SS_RUNTIME/auto-deliver/sofascore-inflight" \
    "$NEW_SS_RUNTIME/auto-deliver/sofascore-inflight"; do
    if [ -e "$marker" ]; then
      echo "ERROR: refusing SofaScore cutover — active marker exists: $marker" >&2
      exit 1
    fi
  done

  # Lock auto-deliver and legacy deploy.lock before pre-copy & drain.
  src_auto_lock_legacy="$LEGACY_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.lock"
  src_auto_lock_new="$NEW_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.lock"
  src_lock_legacy="$LEGACY_SS_RUNTIME/deploy.lock"
  mkdir -p "$(dirname "$src_auto_lock_new")"
  if [ -e "$src_auto_lock_legacy" ] || [ -d "$(dirname "$src_auto_lock_legacy")" ]; then
    exec 7>>"$src_auto_lock_legacy"
    if ! flock -n 7; then
      echo "ERROR: refusing SofaScore cutover — lock busy: $src_auto_lock_legacy" >&2
      exit 1
    fi
  fi
  exec 8>>"$src_auto_lock_new"
  if ! flock -n 8; then
    echo "ERROR: refusing SofaScore cutover — lock busy: $src_auto_lock_new" >&2
    exit 1
  fi
  if [ -e "$src_lock_legacy" ] || [ -d "$(dirname "$src_lock_legacy")" ]; then
    exec 9>>"$src_lock_legacy"
    if ! flock -n 9; then
      echo "ERROR: refusing SofaScore cutover — lock busy: $src_lock_legacy" >&2
      exit 1
    fi
  fi

  busy=$(query_sofascore_busy || true)
  if [ "$busy" = "err" ]; then
    echo "ERROR: refusing SofaScore cutover — metadb query failed" >&2
    exit 1
  fi

  master_sha=$(git -C "$REPO" rev-parse HEAD)
  sha8="${master_sha:0:8}"
  new_release="$SS_RELEASES_DIR/release-$sha8"
  if [ ! -d "$new_release" ]; then
    SOFASCORE_ENV_FILE="$SS_ENV_FILE" bash "$REPO/deploy/sofascore/freeze_release.sh" "$master_sha"
  fi
  if [ "$(git -C "$new_release" --no-optional-locks rev-parse HEAD 2>/dev/null || true)" != "$master_sha" ]; then
    echo "ERROR: $new_release HEAD does not match $master_sha" >&2
    exit 1
  fi

  refresh_slots=$(read_env_key "$SS_ENV_FILE" SOFASCORE_REFRESH_POOL_SLOTS)
  hist_slots=$(read_env_key "$SS_ENV_FILE" SOFASCORE_HISTORY_POOL_SLOTS)
  players_slots=$(read_env_key "$SS_ENV_FILE" SOFASCORE_PLAYERS_POOL_SLOTS)
  refresh_slots="${refresh_slots:-2}"
  hist_slots="${hist_slots:-3}"
  players_slots="${players_slots:-4}"

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2c-sofascore-$ts"
  mkdir -p "$bk" "$ETC_DPF"
  mkdir -p "$NEW_SS_RUNTIME" "$NEW_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/auto-deliver" \
    "$NEW_SS_RUNTIME/legacy-scraper-venv" "$NEW_SS_RUNTIME/gateway-state" \
    "$NEW_SS_RUNTIME/gateway-state-history" "$NEW_SS_RUNTIME/gateway-state-players" \
    "$NEW_SS_RUNTIME/all-men"
  chmod 0755 "$NEW_SS_RUNTIME" "$NEW_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/legacy-scraper-venv"
  chown 0:0 "$NEW_SS_RUNTIME" "$NEW_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/legacy-scraper-venv" 2>/dev/null || true
  chmod 0700 "$NEW_SS_RUNTIME/auto-deliver"
  chmod 0770 "$NEW_SS_RUNTIME/gateway-state" "$NEW_SS_RUNTIME/gateway-state-history" "$NEW_SS_RUNTIME/gateway-state-players"
  chown 0:0 "$NEW_SS_RUNTIME/gateway-state" "$NEW_SS_RUNTIME/gateway-state-history" "$NEW_SS_RUNTIME/gateway-state-players" 2>/dev/null || true
  chmod 0750 "$NEW_SS_RUNTIME/all-men"
  chown 50000:0 "$NEW_SS_RUNTIME/all-men" 2>/dev/null || true
  echo "BACKUP_DIR=$bk"

  env_bak="${SS_ENV_FILE}.prev-stage4-wave2c-$ts"
  cp -p "$SS_ENV_FILE" "$env_bak"
  chmod 0600 "$env_bak"
  printf '%s\n' "$env_bak" | atomic_write "$bk/ss_env_backup_path.txt" 0600
  printf '%s\n' "$old_release" | atomic_write "$bk/ss_old_release.txt" 0644

  local off_was_present=0
  [ -e "$LEGACY_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.off" ] && off_was_present=1

  # Stage online pre-copy while legacy tasks continue finishing.
  : > "$bk/precopy.stamp"
  echo "[$(date -u +%FT%TZ)] starting SofaScore online pre-copy to $NEW_SS_RUNTIME"
  if [ -d "$LEGACY_SS_RUNTIME" ] && [ "$LEGACY_SS_RUNTIME" != "$NEW_SS_RUNTIME" ]; then
    for sub in artifacts auto-deliver legacy-scraper-venv gateway-state gateway-state-history gateway-state-players all-men; do
      if [ -d "$LEGACY_SS_RUNTIME/$sub" ]; then
        sync_tree_live "$LEGACY_SS_RUNTIME/$sub" "$NEW_SS_RUNTIME/$sub" skip_existing
      fi
    done
  fi
  echo "[$(date -u +%FT%TZ)] SofaScore online pre-copy done"

  src_pool=$(read_env_key "$SS_ENV_FILE" SOFASCORE_PROXY_POOL_FILE)
  src_pool="${src_pool:-$LEGACY_SS_RUNTIME/proxys.txt}"
  if [ -f "$src_pool" ] && [ "$src_pool" != "$NEW_SS_PROXY_POOL_FILE" ]; then
    cp -p "$src_pool" "$NEW_SS_PROXY_POOL_FILE"
    chmod 0640 "$NEW_SS_PROXY_POOL_FILE"
    chown 0:0 "$NEW_SS_PROXY_POOL_FILE" 2>/dev/null || true
  fi
  src_fallback=$(read_env_key "$SS_ENV_FILE" SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE)
  src_fallback="${src_fallback:-$LEGACY_SS_RUNTIME/decodo-only-fallback.txt}"
  if [ -f "$src_fallback" ] && [ "$src_fallback" != "$NEW_SS_FALLBACK_PROXY_FILE" ]; then
    cp -p "$src_fallback" "$NEW_SS_FALLBACK_PROXY_FILE"
    chmod 0640 "$NEW_SS_FALLBACK_PROXY_FILE"
    chown 0:0 "$NEW_SS_FALLBACK_PROXY_FILE" 2>/dev/null || true
  fi
  src_tg=$(read_env_key "$SS_ENV_FILE" SOFASCORE_TG_ENV)
  src_tg="${src_tg:-$LEGACY_SS_RUNTIME/telegram.env}"
  if [ -f "$src_tg" ] && [ "$src_tg" != "$NEW_SS_TG_ENV" ]; then
    cp -p "$src_tg" "$NEW_SS_TG_ENV"
    chmod 0600 "$NEW_SS_TG_ENV"
    chown 0:0 "$NEW_SS_TG_ENV" 2>/dev/null || true
  fi

  SS_ROLLBACK_ARMED=1
  SS_POOL_DRAINED=0
  SS_ENV_MODIFIED=0
  SS_DEPLOY_STARTED=0
  ss_on_exit() {
    local exit_rc=$?
    if [ "${SS_ROLLBACK_ARMED:-0}" = "1" ] && [ "$exit_rc" -ne 0 ]; then
      set +e
      echo "ERROR: SofaScore cutover failed (rc=$exit_rc); rolling back..." >&2
      if [ "${SS_ENV_MODIFIED:-0}" = "1" ]; then
        cp -p "$env_bak" "$SS_ENV_FILE"
        chmod 0600 "$SS_ENV_FILE"
      fi
      if [ "${SS_DEPLOY_STARTED:-0}" = "1" ]; then
        SOFASCORE_ENV_FILE="$SS_ENV_FILE" bash "$old_release/deploy/sofascore/deploy.sh" "$old_release" >&2
      fi
      if [ "${SS_POOL_DRAINED:-0}" = "1" ]; then
        docker exec "$SS_SCHEDULER" airflow pools set ingest_scraper_pool "$refresh_slots" 'SofaScore refresh lane' >/dev/null 2>&1 || true
        docker exec "$SS_SCHEDULER" airflow pools set sofascore_history_pool "$hist_slots" 'SofaScore history lane' >/dev/null 2>&1 || true
        docker exec "$SS_SCHEDULER" airflow pools set sofascore_players_pool "$players_slots" 'SofaScore players lane' >/dev/null 2>&1 || true
      fi
      restore_ss_pauses_from_tsv "$bk/sofascore_pre_pauses.tsv"
    fi
    exit "$exit_rc"
  }
  trap ss_on_exit EXIT

  # Always snapshot pre-drain DAG pauses; drain only if busy.
  if [ "$busy" != "0" ]; then
    echo "[$(date -u +%FT%TZ)] draining SofaScore active runs/tasks (busy=$busy)"
    drain_sofascore_for_cutover "$bk" "$old_release" "$refresh_slots" "$hist_slots" "$players_slots"
  else
    : > "$bk/sofascore_pre_pauses.tsv"
    for dag in "${SS_DAGS[@]}"; do
      local p
      p=$(ss_psql "SELECT is_paused FROM dag WHERE dag_id='$dag';" 2>/dev/null || true)
      if [ "$p" = "t" ] || [ "$p" = "f" ]; then
        printf '%s\t%s\n' "$dag" "$p" >> "$bk/sofascore_pre_pauses.tsv"
      else
        echo "ERROR: refusing SofaScore cutover — cannot read is_paused for $dag (got=${p:-empty})" >&2
        exit 1
      fi
    done
  fi

  # Idle delta-sync before repinning env.
  echo "[$(date -u +%FT%TZ)] starting SofaScore post-drain delta-sync"
  if [ -d "$LEGACY_SS_RUNTIME" ] && [ "$LEGACY_SS_RUNTIME" != "$NEW_SS_RUNTIME" ]; then
    for sub in gateway-state gateway-state-history gateway-state-players auto-deliver; do
      if [ -d "$LEGACY_SS_RUNTIME/$sub" ]; then
        sync_tree_live "$LEGACY_SS_RUNTIME/$sub" "$NEW_SS_RUNTIME/$sub" update_and_prune
      fi
    done
    if [ -d "$LEGACY_SS_RUNTIME/artifacts" ]; then
      sync_tree_live "$LEGACY_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/artifacts" skip_existing
    fi
    if [ -d "$LEGACY_SS_RUNTIME/all-men" ]; then
      sync_tree_live "$LEGACY_SS_RUNTIME/all-men" "$NEW_SS_RUNTIME/all-men" update_changed
    fi
  fi
  echo "[$(date -u +%FT%TZ)] SofaScore post-drain delta-sync done"

  # Enforce sofascore_runtime_preflight.py invariants on migrated tree.
  chmod 0755 "$NEW_SS_RUNTIME" "$NEW_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/legacy-scraper-venv"
  chown 0:0 "$NEW_SS_RUNTIME" "$NEW_SS_RUNTIME/artifacts" "$NEW_SS_RUNTIME/legacy-scraper-venv" 2>/dev/null || true
  find "$NEW_SS_RUNTIME/artifacts" -mindepth 1 -maxdepth 1 -type d -exec chmod 0755 {} + -exec chown 0:0 {} + 2>/dev/null || true
  find "$NEW_SS_RUNTIME/artifacts" -type f -exec chmod 0644 {} + -exec chown 0:0 {} + 2>/dev/null || true
  chmod 0700 "$NEW_SS_RUNTIME/auto-deliver"
  chmod 0770 "$NEW_SS_RUNTIME/gateway-state" "$NEW_SS_RUNTIME/gateway-state-history" "$NEW_SS_RUNTIME/gateway-state-players"
  chown 0:0 "$NEW_SS_RUNTIME/gateway-state" "$NEW_SS_RUNTIME/gateway-state-history" "$NEW_SS_RUNTIME/gateway-state-players" 2>/dev/null || true
  chmod 0750 "$NEW_SS_RUNTIME/all-men"
  chown 50000:0 "$NEW_SS_RUNTIME/all-men" 2>/dev/null || true
  [ -f "$NEW_SS_RUNTIME/all-men/snapshot.json" ] && chmod 0644 "$NEW_SS_RUNTIME/all-men/snapshot.json"

  if [ "$off_was_present" = "1" ] && [ ! -e "$NEW_SS_RUNTIME/auto-deliver/sofascore-auto-deliver.off" ]; then
    echo "ERROR: failed to preserve sofascore-auto-deliver.off" >&2
    exit 1
  fi

  # Repin active env keys (and template comments) to /var/lib/dpf/sofascore and /etc/data-platform/.
  SS_ENV_MODIFIED=1
  set_env_key "$SS_ENV_FILE" SOFASCORE_RUNTIME_DIR "$NEW_SS_RUNTIME"
  set_env_key "$SS_ENV_FILE" SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR "$NEW_SS_RUNTIME/all-men"
  set_env_key "$SS_ENV_FILE" SOFASCORE_GATEWAY_STATE_HOST_DIR "$NEW_SS_RUNTIME/gateway-state"
  set_env_key "$SS_ENV_FILE" SOFASCORE_HISTORY_GW_STATE_HOST_DIR "$NEW_SS_RUNTIME/gateway-state-history"
  set_env_key "$SS_ENV_FILE" SOFASCORE_PLAYERS_GW_STATE_HOST_DIR "$NEW_SS_RUNTIME/gateway-state-players"
  set_env_key "$SS_ENV_FILE" SOFASCORE_LEGACY_SCRAPER_VENV_HOST_DIR "$NEW_SS_RUNTIME/legacy-scraper-venv"
  case "$old_artifact" in
    "$LEGACY_SS_RUNTIME"/*)
      cur_artifact_rel="${old_artifact#"$LEGACY_SS_RUNTIME"/}"
      set_env_key "$SS_ENV_FILE" SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST "$NEW_SS_RUNTIME/$cur_artifact_rel"
      ;;
  esac
  case "$src_pool" in
    "$LEGACY_SS_RUNTIME"/*)
      [ -f "$NEW_SS_PROXY_POOL_FILE" ] && set_env_key "$SS_ENV_FILE" SOFASCORE_PROXY_POOL_FILE "$NEW_SS_PROXY_POOL_FILE" 1
      ;;
  esac
  case "$src_fallback" in
    "$LEGACY_SS_RUNTIME"/*)
      [ -f "$NEW_SS_FALLBACK_PROXY_FILE" ] && set_env_key "$SS_ENV_FILE" SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE "$NEW_SS_FALLBACK_PROXY_FILE" 1
      ;;
  esac
  case "$src_tg" in
    "$LEGACY_SS_RUNTIME"/*)
      [ -f "$NEW_SS_TG_ENV" ] && set_env_key "$SS_ENV_FILE" SOFASCORE_TG_ENV "$NEW_SS_TG_ENV" 1
      ;;
  esac
  set_env_key "$SS_ENV_FILE" SOFASCORE_AUTO_STATE_DIR "$NEW_SS_RUNTIME/auto-deliver" 1
  set_env_key "$SS_ENV_FILE" SOFASCORE_AUTO_LOG "$NEW_SS_RUNTIME/auto-deliver/auto_deliver.log" 1
  ss_deploy_lock=$(read_env_key "$SS_ENV_FILE" SOFASCORE_DEPLOY_LOCK)
  case "$ss_deploy_lock" in
    "$LEGACY_SS_RUNTIME"/*) set_env_key "$SS_ENV_FILE" SOFASCORE_DEPLOY_LOCK "$NEW_SS_RUNTIME/deploy.lock" 1 ;;
  esac
  ss_evidence=$(read_env_key "$SS_ENV_FILE" SOFASCORE_REFRESH_EVIDENCE_DIR)
  case "$ss_evidence" in
    "$LEGACY_SS_RUNTIME"/*) set_env_key "$SS_ENV_FILE" SOFASCORE_REFRESH_EVIDENCE_DIR "$NEW_SS_RUNTIME/${ss_evidence#"$LEGACY_SS_RUNTIME"/}" 1 ;;
  esac
  rewrite_env_comments_prefix "$SS_ENV_FILE" "$LEGACY_SS_RUNTIME" "$NEW_SS_RUNTIME"

  # Close legacy deploy.lock fd before deploy.sh acquires new $NEW_SS_RUNTIME/deploy.lock.
  exec 9>&- || true
  SS_DEPLOY_STARTED=1
  echo "[$(date -u +%FT%TZ)] running $new_release/deploy/sofascore/deploy.sh"
  SOFASCORE_ENV_FILE="$SS_ENV_FILE" bash "$new_release/deploy/sofascore/deploy.sh" "$new_release" "$old_release"
  SS_POOL_DRAINED=0

  restore_ss_pauses_from_tsv "$bk/sofascore_pre_pauses.tsv"

  # Verify mounts and PidsLimit=4096 across scheduler and all 3 gateways.
  ss_sched_allmen=$(read_container_mount "$SS_SCHEDULER" /opt/airflow/runtime/sofascore/all-men)
  ss_gw_main_st=$(read_container_mount "$SS_GW_MAIN" /opt/airflow/logs/sofascore_proxy_filter)
  ss_gw_hist_st=$(read_container_mount "$SS_GW_HIST" /opt/airflow/logs/sofascore_proxy_filter)
  ss_gw_players_st=$(read_container_mount "$SS_GW_PLAYERS" /opt/airflow/logs/sofascore_proxy_filter)
  if [ "$ss_sched_allmen" != "$NEW_SS_RUNTIME/all-men" ] \
    || [ "$ss_gw_main_st" != "$NEW_SS_RUNTIME/gateway-state" ] \
    || [ "$ss_gw_hist_st" != "$NEW_SS_RUNTIME/gateway-state-history" ] \
    || [ "$ss_gw_players_st" != "$NEW_SS_RUNTIME/gateway-state-players" ]; then
    echo "ERROR: SofaScore mount mismatch after deploy (allmen=$ss_sched_allmen, gw=$ss_gw_main_st, hist=$ss_gw_hist_st, players=$ss_gw_players_st)" >&2
    exit 1
  fi
  pids_s=$(read_container_pids "$SS_SCHEDULER")
  pids_m=$(read_container_pids "$SS_GW_MAIN")
  pids_h=$(read_container_pids "$SS_GW_HIST")
  pids_p=$(read_container_pids "$SS_GW_PLAYERS")
  if [ "$pids_s" != "4096" ] || [ "$pids_m" != "4096" ] || [ "$pids_h" != "4096" ] || [ "$pids_p" != "4096" ]; then
    echo "ERROR: SofaScore PidsLimit mismatch after deploy (sched=$pids_s, main=$pids_m, hist=$pids_h, players=$pids_p)" >&2
    exit 1
  fi

  mkdir -p "$LIBEXEC_DIR/sofascore"
  atomic_install "$REPO/deploy/sofascore/auto_deliver.sh" "$LIBEXEC_DIR/sofascore/auto_deliver.sh" 0755
  atomic_install "$REPO/deploy/sofascore/env.sh" "$LIBEXEC_DIR/sofascore/env.sh" 0644
  atomic_install "$REPO/deploy/sofascore/run_from_release.sh" "$LIBEXEC_DIR/sofascore/run_from_release.sh" 0755

  sync_watchdog_and_logrotate "$bk"
  atomic_symlink "release-$sha8" "$SS_RELEASES_DIR/current"
  SS_ROLLBACK_ARMED=0
  trap - EXIT
  echo "SOFASCORE_RELEASE_ROOT=$new_release"
  echo "SOFASCORE_RUNTIME_DIR=$NEW_SS_RUNTIME"
  echo "APPLY_SOFASCORE_RESULT=OK"
}

apply_sofascore_bg_mode() {
  mkdir -p "$(dirname "$SOFASCORE_BG_LOG")"
  if systemctl is-active --quiet "$SOFASCORE_BG_UNIT" 2>/dev/null; then
    echo "ERROR: $SOFASCORE_BG_UNIT is already running" >&2
    exit 1
  fi
  systemd-run --unit="$SOFASCORE_BG_UNIT" --collect \
    -p StandardOutput="append:$SOFASCORE_BG_LOG" \
    -p StandardError="append:$SOFASCORE_BG_LOG" \
    bash "$REPO/deploy/watchdog/stage4_wave2c_cutover.sh" --apply-sofascore
  echo "STARTED_UNIT=$SOFASCORE_BG_UNIT"
  echo "LOG=$SOFASCORE_BG_LOG"
}

cleanup_sofascore_legacy_mode() {
  local ss_sched_allmen ss_gw_main_st ss_gw_hist_st ss_gw_players_st rc ts bk
  for marker in \
    "$LEGACY_SS_RUNTIME/auto-deliver/sofascore-inflight" \
    "$NEW_SS_RUNTIME/auto-deliver/sofascore-inflight"; do
    if [ -e "$marker" ]; then
      echo "ERROR: refusing SofaScore cleanup — inflight marker exists: $marker" >&2
      exit 1
    fi
  done

  ss_sched_allmen=$(read_container_mount "$SS_SCHEDULER" /opt/airflow/runtime/sofascore/all-men)
  ss_gw_main_st=$(read_container_mount "$SS_GW_MAIN" /opt/airflow/logs/sofascore_proxy_filter)
  ss_gw_hist_st=$(read_container_mount "$SS_GW_HIST" /opt/airflow/logs/sofascore_proxy_filter)
  ss_gw_players_st=$(read_container_mount "$SS_GW_PLAYERS" /opt/airflow/logs/sofascore_proxy_filter)
  if [ "$ss_sched_allmen" != "$NEW_SS_RUNTIME/all-men" ] \
    || [ "$ss_gw_main_st" != "$NEW_SS_RUNTIME/gateway-state" ] \
    || [ "$ss_gw_hist_st" != "$NEW_SS_RUNTIME/gateway-state-history" ] \
    || [ "$ss_gw_players_st" != "$NEW_SS_RUNTIME/gateway-state-players" ]; then
    echo "ERROR: refusing SofaScore cleanup — SofaScore mounts not on $NEW_SS_RUNTIME" >&2
    exit 1
  fi

  if [ ! -r "$SS_ENV_FILE" ]; then
    echo "ERROR: refusing SofaScore cleanup — unreadable $SS_ENV_FILE" >&2
    exit 1
  fi
  rc=0
  env_active_references "$SS_ENV_FILE" "$LEGACY_SS_RUNTIME" || rc=$?
  if [ "$rc" -eq 0 ]; then
    echo "ERROR: refusing SofaScore cleanup — $SS_ENV_FILE active lines still reference $LEGACY_SS_RUNTIME" >&2
    exit 1
  elif [ "$rc" -ne 1 ]; then
    exit 1
  fi

  check_all_containers_no_legacy_mounts "$LEGACY_SS_RUNTIME"

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2c-sofascore-legacy-$ts"
  mkdir -p "$bk"
  chmod 0700 "$bk"
  if [ -d "$LEGACY_SS_RUNTIME" ]; then
    (
      cd "$LEGACY_SS_RUNTIME"
      tar --exclude='*.env*' --exclude='*proxy*' --exclude='*proxys*' --exclude='*proxies*' \
        --exclude='*fallback*' --exclude='*.key' --exclude='*.pem' --exclude='*.token' \
        --exclude='all-men' --exclude='gateway-state*' --exclude='canary-*' \
        --exclude='legacy-scraper-venv' -cf - .
    ) | tar -xf - -C "$bk"
    rm -rf "$LEGACY_SS_RUNTIME"
    echo "REMOVED_LEGACY_PATH=$LEGACY_SS_RUNTIME"
  fi
  echo "LEGACY_BACKUP_DIR=$bk"
  echo "CLEANUP_SOFASCORE_LEGACY_RESULT=OK"
}

rewrite_fotmob_crontab() {
  local old_path="$1" new_path="$2"
  sed -e "s#${old_path}/logs#${new_path}/logs#g"
}

apply_fotmob_mode() {
  local busy lock_file fm_plat_env old_sha dirty ts bk env_bak
  local new_dags new_logs new_ignore pids_fm health_fm errs cron_tmp f

  check_repo_clean
  if [ ! -r "$FM_ENV_FILE" ]; then
    echo "ERROR: refusing FotMob cutover — unreadable $FM_ENV_FILE" >&2
    exit 1
  fi
  if [ ! -d "$LEGACY_FM_WORKTREE" ]; then
    echo "ERROR: refusing FotMob cutover — legacy worktree missing: $LEGACY_FM_WORKTREE" >&2
    exit 1
  fi
  if [ -e "$STATE_DIR/fotmob-b6-inflight" ]; then
    echo "ERROR: refusing FotMob cutover — active marker exists: $STATE_DIR/fotmob-b6-inflight" >&2
    exit 1
  fi
  lock_file="$STATE_DIR/fotmob-auto-deliver.lock"
  mkdir -p "$(dirname "$lock_file")"
  exec 6>>"$lock_file"
  if ! flock -n 6; then
    echo "ERROR: refusing FotMob cutover — lock busy: $lock_file" >&2
    exit 1
  fi

  if pgrep -f 'driver\.sh|run_fotmob_scraper\.py' >/dev/null 2>&1; then
    echo "ERROR: refusing FotMob cutover — active FotMob campaign/scraper process running" >&2
    exit 1
  fi
  busy=$(query_fotmob_busy || true)
  if [ "$busy" = "err" ] || [ "$busy" != "0" ]; then
    echo "ERROR: refusing FotMob cutover — metadb busy=$busy" >&2
    exit 1
  fi
  dirty=$(git -C "$LEGACY_FM_WORKTREE" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: refusing FotMob cutover — $LEGACY_FM_WORKTREE has tracked modifications" >&2
    exit 1
  fi

  old_sha=$(git -C "$LEGACY_FM_WORKTREE" --no-optional-locks rev-parse HEAD)
  if [[ ! "$old_sha" =~ ^[0-9a-f]{40}$ ]]; then
    echo "ERROR: refusing FotMob cutover — invalid HEAD SHA in $LEGACY_FM_WORKTREE" >&2
    exit 1
  fi
  fm_plat_env=$(read_env_key "$FM_ENV_FILE" FOTMOB_PLATFORM_ENV_FILE)
  if [ -z "$fm_plat_env" ] || [ ! -r "$fm_plat_env" ]; then
    echo "ERROR: refusing FotMob cutover — FOTMOB_PLATFORM_ENV_FILE unreadable (${fm_plat_env:-empty})" >&2
    exit 1
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2c-fotmob-$ts"
  mkdir -p "$bk" "$ETC_DPF" "$NEW_FM_RUNTIME" "$(dirname "$NEW_FM_WORKTREE")"
  chmod 0755 "$(dirname "$NEW_FM_WORKTREE")" "$NEW_FM_RUNTIME"
  echo "BACKUP_DIR=$bk"

  env_bak="${FM_ENV_FILE}.prev-stage4-wave2c-$ts"
  cp -p "$FM_ENV_FILE" "$env_bak"
  chmod 0600 "$env_bak"
  printf '%s\n' "$env_bak" | atomic_write "$bk/fm_env_backup_path.txt" 0600
  printf '%s\n' "$old_sha" | atomic_write "$bk/fm_old_sha.txt" 0644

  # Create /opt/fotmob/b6-runtime worktree on exact same SHA.
  if [ ! -d "$NEW_FM_WORKTREE" ]; then
    local legacy_branch
    legacy_branch=$(git -C "$LEGACY_FM_WORKTREE" --no-optional-locks symbolic-ref --short -q HEAD || true)
    git -C "$LEGACY_FM_WORKTREE" checkout -q --detach "$old_sha"
    if ! (
      umask 0022
      git -C "$REPO" worktree add -q -B deploy/fotmob-b6-master "$NEW_FM_WORKTREE" "$old_sha"
    ); then
      [ -n "$legacy_branch" ] && git -C "$LEGACY_FM_WORKTREE" checkout -q "$legacy_branch" 2>/dev/null || true
      echo "ERROR: failed creating FotMob worktree at $NEW_FM_WORKTREE" >&2
      exit 1
    fi
    chmod 0755 "$NEW_FM_WORKTREE"
    git -C "$REPO" worktree lock --reason "production FotMob b6 runtime (#2882)" "$NEW_FM_WORKTREE" 2>/dev/null || true
  fi
  mkdir -p "$NEW_FM_WORKTREE/logs"
  if [ -d "$LEGACY_FM_WORKTREE/logs" ] && [ "$LEGACY_FM_WORKTREE" != "$NEW_FM_WORKTREE" ]; then
    sync_tree_live "$LEGACY_FM_WORKTREE/logs" "$NEW_FM_WORKTREE/logs" skip_existing
  fi
  chmod 0750 "$NEW_FM_WORKTREE/logs"
  chown 50000:0 "$NEW_FM_WORKTREE/logs" 2>/dev/null || true

  if [ -f "$LEGACY_FM_RUNTIME/airflowignore-fotmob.v2" ]; then
    atomic_install "$LEGACY_FM_RUNTIME/airflowignore-fotmob.v2" "$NEW_FM_IGNORE_FILE" 0644
    chown 0:0 "$NEW_FM_IGNORE_FILE" 2>/dev/null || true
  elif [ ! -f "$NEW_FM_IGNORE_FILE" ]; then
    echo "ERROR: missing airflowignore-fotmob.v2 in $LEGACY_FM_RUNTIME" >&2
    exit 1
  fi

  if [ -d "$LEGACY_FM_CAMPAIGN" ] && [ "$LEGACY_FM_CAMPAIGN" != "$NEW_FM_CAMPAIGN" ]; then
    mkdir -p "$NEW_FM_CAMPAIGN"
    sync_tree_live "$LEGACY_FM_CAMPAIGN" "$NEW_FM_CAMPAIGN" skip_existing
    if [ -f "$NEW_FM_CAMPAIGN/driver.sh" ]; then
      python3 - "$NEW_FM_CAMPAIGN/driver.sh" "$LEGACY_FM_CAMPAIGN" "$NEW_FM_CAMPAIGN" "$LEGACY_FM_WORKTREE" "$NEW_FM_WORKTREE" <<'PY'
import sys

p, old_dir, new_dir, old_tree, new_tree = sys.argv[1:6]
with open(p, "r", encoding="utf-8") as fh:
    text = fh.read()
text = text.replace(f"DIR={old_dir}", f"DIR={new_dir}")
text = text.replace(f"TREE=${{TREE:-{old_tree}}}", f"TREE=${{TREE:-{new_tree}}}")
with open(p, "w", encoding="utf-8") as fh:
    fh.write(text)
PY
      chmod 0755 "$NEW_FM_CAMPAIGN/driver.sh"
    fi
  fi

  for ef in "$LEGACY_FM_RUNTIME"/*.env; do
    if [ -f "$ef" ]; then
      cp -p "$ef" "$ETC_DPF/$(basename "$ef")"
      chmod 0600 "$ETC_DPF/$(basename "$ef")"
    fi
  done

  FM_ROLLBACK_ARMED=1
  fm_on_exit() {
    local exit_rc=$?
    if [ "${FM_ROLLBACK_ARMED:-0}" = "1" ] && [ "$exit_rc" -ne 0 ]; then
      set +e
      echo "ERROR: FotMob cutover failed (rc=$exit_rc); rolling back..." >&2
      cp -p "$env_bak" "$FM_ENV_FILE"
      chmod 0600 "$FM_ENV_FILE"
      docker compose -p fotmob-airflow \
        -f "$REPO/deploy/fotmob/isolated.compose.yaml" \
        --env-file "$fm_plat_env" --env-file "$FM_ENV_FILE" \
        up -d --no-deps --force-recreate airflow-scheduler >&2
    fi
    exit "$exit_rc"
  }
  trap fm_on_exit EXIT

  set_env_key "$FM_ENV_FILE" FOTMOB_RELEASE_ROOT "$NEW_FM_WORKTREE"
  set_env_key "$FM_ENV_FILE" FOTMOB_DAGBAG_IGNORE_FILE "$NEW_FM_IGNORE_FILE"
  set_env_key "$FM_ENV_FILE" FOTMOB_CAMPAIGN_DIR "$NEW_FM_CAMPAIGN" 1
  rewrite_env_comments_prefix "$FM_ENV_FILE" "$LEGACY_FM_WORKTREE" "$NEW_FM_WORKTREE"
  rewrite_env_comments_prefix "$FM_ENV_FILE" "$LEGACY_FM_RUNTIME" "$NEW_FM_RUNTIME"
  rewrite_env_comments_prefix "$FM_ENV_FILE" "$LEGACY_FM_CAMPAIGN" "$NEW_FM_CAMPAIGN"

  docker compose -p fotmob-airflow \
    -f "$REPO/deploy/fotmob/isolated.compose.yaml" \
    --env-file "$fm_plat_env" --env-file "$FM_ENV_FILE" \
    up -d --no-deps --force-recreate airflow-scheduler

  health_fm=""
  for _ in $(seq 1 30); do
    health_fm=$(read_container_health "$FM_SCHEDULER")
    [ "$health_fm" = "healthy" ] && break
    sleep 5
  done
  if [ "$health_fm" != "healthy" ]; then
    echo "ERROR: $FM_SCHEDULER unhealthy after recreate (health=${health_fm:-empty})" >&2
    exit 1
  fi
  new_dags=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags)
  new_logs=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/logs)
  new_ignore=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags/.airflowignore)
  pids_fm=$(read_container_pids "$FM_SCHEDULER")
  if [ "$new_dags" != "$NEW_FM_WORKTREE/dags" ] \
    || [ "$new_logs" != "$NEW_FM_WORKTREE/logs" ] \
    || [ "$new_ignore" != "$NEW_FM_IGNORE_FILE" ]; then
    echo "ERROR: FotMob mount mismatch after recreate (dags=$new_dags, logs=$new_logs, ignore=$new_ignore)" >&2
    exit 1
  fi
  if [ "$pids_fm" != "4096" ]; then
    echo "ERROR: FotMob PidsLimit mismatch after recreate (got=$pids_fm)" >&2
    exit 1
  fi
  errs=$(docker exec "$FM_METADB" psql -U airflow -d airflow -At -c "SELECT count(*) FROM import_error;" 2>/dev/null || echo err)
  if [ "$errs" != "0" ]; then
    echo "ERROR: FotMob import_error=$errs after recreate" >&2
    exit 1
  fi

  # Update root crontab FotMob log prune path.
  if crontab -l > "$bk/crontab.before" 2>/dev/null; then
    cron_tmp="$bk/crontab.after"
    rewrite_fotmob_crontab "$LEGACY_FM_WORKTREE" "$NEW_FM_WORKTREE" < "$bk/crontab.before" > "$cron_tmp"
    if ! cmp -s "$bk/crontab.before" "$cron_tmp"; then
      crontab "$cron_tmp"
    fi
  fi

  sync_watchdog_and_logrotate "$bk"
  FM_ROLLBACK_ARMED=0
  trap - EXIT
  echo "FOTMOB_RELEASE_ROOT=$NEW_FM_WORKTREE"
  echo "FOTMOB_DAGBAG_IGNORE_FILE=$NEW_FM_IGNORE_FILE"
  echo "FOTMOB_CAMPAIGN_DIR=$NEW_FM_CAMPAIGN"
  echo "APPLY_FOTMOB_RESULT=OK"
}

cleanup_fotmob_legacy_mode() {
  local new_dags new_logs new_ignore rc ts bk
  if [ -e "$STATE_DIR/fotmob-b6-inflight" ]; then
    echo "ERROR: refusing FotMob cleanup — inflight marker exists" >&2
    exit 1
  fi
  new_dags=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags)
  new_logs=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/logs)
  new_ignore=$(read_container_mount "$FM_SCHEDULER" /opt/airflow/dags/.airflowignore)
  if [ "$new_dags" != "$NEW_FM_WORKTREE/dags" ] \
    || [ "$new_logs" != "$NEW_FM_WORKTREE/logs" ] \
    || [ "$new_ignore" != "$NEW_FM_IGNORE_FILE" ]; then
    echo "ERROR: refusing FotMob cleanup — scheduler mounts not on new paths" >&2
    exit 1
  fi
  if [ ! -r "$FM_ENV_FILE" ]; then
    echo "ERROR: refusing FotMob cleanup — unreadable $FM_ENV_FILE" >&2
    exit 1
  fi
  rc=0
  env_active_references "$FM_ENV_FILE" "$LEGACY_FM_WORKTREE" "$LEGACY_FM_RUNTIME" "$LEGACY_FM_CAMPAIGN" || rc=$?
  if [ "$rc" -eq 0 ]; then
    echo "ERROR: refusing FotMob cleanup — $FM_ENV_FILE active lines still reference legacy FotMob dirs" >&2
    exit 1
  elif [ "$rc" -ne 1 ]; then
    exit 1
  fi

  check_all_containers_no_legacy_mounts "$LEGACY_FM_WORKTREE" "$LEGACY_FM_RUNTIME" "$LEGACY_FM_CAMPAIGN"

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave2c-fotmob-legacy-$ts"
  mkdir -p "$bk"
  chmod 0700 "$bk"
  if [ -d "$LEGACY_FM_RUNTIME" ]; then
    mkdir -p "$bk/fotmob-runtime"
    (
      cd "$LEGACY_FM_RUNTIME"
      tar --exclude='*.env*' --exclude='*proxy*' --exclude='*proxys*' --exclude='*proxies*' \
        --exclude='*fallback*' --exclude='*.key' --exclude='*.pem' --exclude='*.token' -cf - .
    ) | tar -xf - -C "$bk/fotmob-runtime"
    rm -rf "$LEGACY_FM_RUNTIME"
    echo "REMOVED_LEGACY_PATH=$LEGACY_FM_RUNTIME"
  fi
  if [ -d "$LEGACY_FM_CAMPAIGN" ]; then
    mkdir -p "$bk/fotmob-history-backfill"
    (
      cd "$LEGACY_FM_CAMPAIGN"
      tar --exclude='*.env*' --exclude='*proxy*' --exclude='*proxys*' --exclude='*proxies*' \
        --exclude='*fallback*' --exclude='*.key' --exclude='*.pem' --exclude='*.token' -cf - .
    ) | tar -xf - -C "$bk/fotmob-history-backfill"
    rm -rf "$LEGACY_FM_CAMPAIGN"
    echo "REMOVED_LEGACY_PATH=$LEGACY_FM_CAMPAIGN"
  fi
  if [ -d "$LEGACY_FM_WORKTREE" ]; then
    git -C "$REPO" worktree unlock "$LEGACY_FM_WORKTREE" 2>/dev/null || true
    git -C "$REPO" worktree remove --force "$LEGACY_FM_WORKTREE" 2>/dev/null || rm -rf "$LEGACY_FM_WORKTREE"
    echo "REMOVED_LEGACY_PATH=$LEGACY_FM_WORKTREE"
  fi
  echo "LEGACY_BACKUP_DIR=$bk"
  echo "CLEANUP_FOTMOB_LEGACY_RESULT=OK"
}

rollback_mode() {
  local bk="$1" env_bak f
  if [ -z "$bk" ] || [ ! -d "$bk" ]; then
    echo "ERROR: rollback requires an existing BACKUP_DIR" >&2
    exit 2
  fi
  for f in status_page.py fotmob_backup.sh fotmob_red_wave_watch.py worktree_janitor.py; do
    if [ -f "$bk/$f.before" ]; then
      atomic_install "$bk/$f.before" "$WATCHDOG_DIR/$f" 0755
    fi
  done
  [ -f "$bk/dpf-watchdog-varlib.before" ] && atomic_install "$bk/dpf-watchdog-varlib.before" "$LOGROTATE_FILE" 0644
  [ -f "$bk/crontab.before" ] && crontab "$bk/crontab.before"
  if [ -f "$bk/ss_env_backup_path.txt" ]; then
    env_bak=$(cat "$bk/ss_env_backup_path.txt")
    if [ -f "$env_bak" ]; then
      cp -p "$env_bak" "$SS_ENV_FILE"
      chmod 0600 "$SS_ENV_FILE"
      echo "RESTORED_SOFASCORE_ENV=OK"
    else
      echo "ERROR: missing recorded SofaScore env backup: $env_bak" >&2
      exit 1
    fi
  fi
  if [ -f "$bk/fm_env_backup_path.txt" ]; then
    env_bak=$(cat "$bk/fm_env_backup_path.txt")
    if [ -f "$env_bak" ]; then
      cp -p "$env_bak" "$FM_ENV_FILE"
      chmod 0600 "$FM_ENV_FILE"
      echo "RESTORED_FOTMOB_ENV=OK"
    else
      echo "ERROR: missing recorded FotMob env backup: $env_bak" >&2
      exit 1
    fi
  fi
  echo "ROLLBACK_RESULT=OK"
}

case "$MODE" in
  --check) check_mode ;;
  --apply-sofascore) apply_sofascore_mode ;;
  --apply-sofascore-bg) apply_sofascore_bg_mode ;;
  --cleanup-sofascore-legacy) cleanup_sofascore_legacy_mode ;;
  --apply-fotmob) apply_fotmob_mode ;;
  --cleanup-fotmob-legacy) cleanup_fotmob_legacy_mode ;;
  --rollback) rollback_mode "$ROLLBACK_DIR" ;;
  *)
    echo "Usage: $0 [--check | --apply-sofascore | --apply-sofascore-bg | --cleanup-sofascore-legacy | --apply-fotmob | --cleanup-fotmob-legacy | --rollback <BACKUP_DIR>]" >&2
    exit 2
    ;;
esac
