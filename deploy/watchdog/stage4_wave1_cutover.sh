#!/usr/bin/env bash
# Stage 4 Wave 1 cutover (#2882 step 1 + Safe Auto-Deliver guards for ESPN, ClubElo, Understat).
# Modes:
#   --check                 Read-only inspection (default)
#   --apply                 Migrate dirs, install libexec scripts/guards, update logrotate & crontab
#   --cleanup-legacy        Remove legacy /root dirs ONLY after espn-live is mounted on /opt/espn/releases/
#   --rollback <BACKUP_DIR> Restore crontab, status_page.py, logrotate, and legacy auto-deliver scripts
set -euo pipefail

MODE="${1:---check}"
ROLLBACK_DIR="${2:-}"

REPO="${REPO:-/root/data-platform-football}"
WATCHDOG_DIR="${WATCHDOG_DIR:-/root/watchdog}"
LIBEXEC_DIR="${LIBEXEC_DIR:-/usr/local/libexec}"
VARLIB_DPF="${VARLIB_DPF:-/var/lib/dpf}"
ESPN_RELEASES="${ESPN_RELEASES:-/opt/espn/releases}"
BACKUP_ROOT="${BACKUP_ROOT:-$VARLIB_DPF/watchdog/backups}"
LOGROTATE_FILE="${LOGROTATE_FILE:-/etc/logrotate.d/dpf-watchdog-varlib}"

LEGACY_ESPN_DEPLOY="${LEGACY_ESPN_DEPLOY:-/root/espn-deploy}"
LEGACY_ESPN_GLOB_PARENT="${LEGACY_ESPN_GLOB_PARENT:-/root}"
LEGACY_CLUBELO_DELIVERIES="${LEGACY_CLUBELO_DELIVERIES:-/root/clubelo-deliveries}"
LEGACY_UNDERSTAT_DELIVERIES="${LEGACY_UNDERSTAT_DELIVERIES:-/root/understat-deliveries}"
LEGACY_CLUBELO_SCRIPT="${LEGACY_CLUBELO_SCRIPT:-/root/clubelo-auto-deliver.sh}"
LEGACY_UNDERSTAT_SCRIPT="${LEGACY_UNDERSTAT_SCRIPT:-/root/understat-auto-deliver.sh}"

ESPN_CONTAINER="${ESPN_CONTAINER:-espn-live-airflow-scheduler-1}"
ESPN_NEW_STATE="$VARLIB_DPF/espn/state"
CLUBELO_NEW_OUT="$VARLIB_DPF/clubelo/deliveries"
UNDERSTAT_NEW_OUT="$VARLIB_DPF/understat/deliveries"
OLD_CRON_ESPN="/root/espn-deploy/auto_deliver.py"
NEW_CRON_ESPN="$LIBEXEC_DIR/espn/auto_deliver.py"
OLD_CRON_CLUBELO="/root/clubelo-auto-deliver.sh"
NEW_CRON_CLUBELO="$LIBEXEC_DIR/clubelo/auto_deliver.sh"
OLD_CRON_UNDERSTAT="/root/understat-auto-deliver.sh"
NEW_CRON_UNDERSTAT="$LIBEXEC_DIR/understat/auto_deliver.sh"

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

read_espn_mount() {
  docker inspect "$ESPN_CONTAINER" \
    --format '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' 2>/dev/null || true
}

render_logrotate() {
  cat <<'EOF'
/var/lib/dpf/watchdog/*.log
/var/lib/dpf/sofascore/pipeline-watchdog/watchdog.log
/var/lib/dpf/clubelo/deliveries/*.log
/var/lib/dpf/understat/deliveries/*.log {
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

rewrite_crontab() {
  sed \
    -e "s#${OLD_CRON_ESPN}#${NEW_CRON_ESPN}#g" \
    -e "s#${OLD_CRON_CLUBELO}#${NEW_CRON_CLUBELO}#g" \
    -e "s#${OLD_CRON_UNDERSTAT}#${NEW_CRON_UNDERSTAT}#g"
}

materialize_espn_release() {
  local sha="$1"
  local dest="$ESPN_RELEASES/release-${sha}"
  local tmp="$ESPN_RELEASES/.release-${sha}.tmp.$$"
  if [ -d "$dest" ]; then
    echo "ESPN_RELEASE_EXISTS=$dest"
  else
    rm -rf "$tmp"
    mkdir -p "$tmp"
    git -C "$REPO" archive "$sha" -- deploy/espn scrapers configs/espn | tar -x -C "$tmp"
    chmod -R a-w "$tmp"
    mv "$tmp" "$dest"
    echo "ESPN_RELEASE_CREATED=$dest"
  fi
  if [ ! -e "$ESPN_RELEASES/current" ] && [ ! -L "$ESPN_RELEASES/current" ]; then
    local link_tmp="$ESPN_RELEASES/.current.tmp.$$"
    ln -s "release-${sha}" "$link_tmp"
    mv -Tf "$link_tmp" "$ESPN_RELEASES/current"
    echo "ESPN_CURRENT_LINK=release-${sha}"
  fi
}

check_mode() {
  echo "=== Stage 4 Wave 1 check (read-only) ==="
  echo "REPO=$REPO HEAD=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo missing)"
  echo "ESPN_MOUNT=$(read_espn_mount)"
  echo "LEGACY_ESPN_DEPLOY=$([ -d "$LEGACY_ESPN_DEPLOY" ] && echo present || echo absent)"
  echo "LEGACY_ESPN_ACCEPTED=$(cat "$LEGACY_ESPN_DEPLOY/state/accepted" 2>/dev/null || echo absent)"
  echo "NEW_ESPN_ACCEPTED=$(cat "$ESPN_NEW_STATE/accepted" 2>/dev/null || echo absent)"
  echo "NEW_ESPN_CURRENT=$(readlink "$ESPN_RELEASES/current" 2>/dev/null || echo absent)"
  echo "LEGACY_CLUBELO_DELIVERIES=$([ -d "$LEGACY_CLUBELO_DELIVERIES" ] && echo present || echo absent)"
  echo "NEW_CLUBELO_DELIVERIES=$([ -d "$CLUBELO_NEW_OUT" ] && echo present || echo absent)"
  echo "LEGACY_UNDERSTAT_DELIVERIES=$([ -d "$LEGACY_UNDERSTAT_DELIVERIES" ] && echo present || echo absent)"
  echo "NEW_UNDERSTAT_DELIVERIES=$([ -d "$UNDERSTAT_NEW_OUT" ] && echo present || echo absent)"
  echo "UNDERSTAT_OFF=$([ -e "$WATCHDOG_DIR/state/understat-auto-deliver.off" ] && echo present || echo absent)"
  echo "LIBEXEC_SHARED_GUARD=$([ -x "$LIBEXEC_DIR/shared/safe_auto_deliver_guard.py" ] && echo installed || echo missing)"
  echo "LIBEXEC_ESPN_AUTO=$([ -x "$LIBEXEC_DIR/espn/auto_deliver.py" ] && echo installed || echo missing)"
  echo "LIBEXEC_CLUBELO_AUTO=$([ -x "$LIBEXEC_DIR/clubelo/auto_deliver.sh" ] && echo installed || echo missing)"
  echo "LIBEXEC_UNDERSTAT_AUTO=$([ -x "$LIBEXEC_DIR/understat/auto_deliver.sh" ] && echo installed || echo missing)"
  echo "LOGROTATE_HAS_CLUBELO=$(grep -qs "$CLUBELO_NEW_OUT" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "LOGROTATE_HAS_UNDERSTAT=$(grep -qs "$UNDERSTAT_NEW_OUT" "$LOGROTATE_FILE" && echo yes || echo no)"
  echo "CRONTAB_MATCHING_LINES:"
  (crontab -l 2>/dev/null || true) | grep -E "espn-deploy/auto_deliver|clubelo-auto-deliver|understat-auto-deliver|libexec/(espn|clubelo|understat)/auto_deliver" || echo "  (none)"
  echo "LEGACY_ESPN_RELEASES:"
  find "$LEGACY_ESPN_GLOB_PARENT" -maxdepth 1 -name 'espn-release-*' -type d 2>/dev/null | sort || echo "  (none)"
  echo "CHECK_RESULT=OK"
}

apply_mode() {
  local dirty ts bk master_sha accepted_sha
  dirty=$(git -C "$REPO" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: $REPO has tracked local modifications" >&2
    exit 1
  fi
  for rel in \
    deploy/shared/safe_auto_deliver_guard.py \
    deploy/espn/safe_auto_deliver_guard.py \
    deploy/espn/auto_deliver.py \
    deploy/clubelo/auto_deliver.sh \
    deploy/understat/auto_deliver.sh \
    deploy/watchdog/status_page.py; do
    if [ ! -f "$REPO/$rel" ]; then
      echo "ERROR: missing required file $REPO/$rel" >&2
      exit 1
    fi
  done

  master_sha=$(git -C "$REPO" rev-parse HEAD)
  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave1-$ts"
  mkdir -p "$bk" \
    "$ESPN_RELEASES" \
    "$ESPN_NEW_STATE" \
    "$CLUBELO_NEW_OUT" \
    "$UNDERSTAT_NEW_OUT" \
    "$LIBEXEC_DIR/shared" \
    "$LIBEXEC_DIR/espn" \
    "$LIBEXEC_DIR/clubelo" \
    "$LIBEXEC_DIR/understat"

  echo "BACKUP_DIR=$bk"
  crontab -l > "$bk/crontab.before" 2>/dev/null || : > "$bk/crontab.before"
  [ -f "$WATCHDOG_DIR/status_page.py" ] && cp -a "$WATCHDOG_DIR/status_page.py" "$bk/status_page.py.before"
  [ -f "$LOGROTATE_FILE" ] && cp -a "$LOGROTATE_FILE" "$bk/dpf-watchdog-varlib.before"
  [ -d "$LEGACY_ESPN_DEPLOY/state" ] && cp -a "$LEGACY_ESPN_DEPLOY/state" "$bk/espn-state.before"
  [ -f "$LEGACY_CLUBELO_SCRIPT" ] && cp -a "$LEGACY_CLUBELO_SCRIPT" "$bk/clubelo-auto-deliver.sh.before"
  [ -f "$LEGACY_UNDERSTAT_SCRIPT" ] && cp -a "$LEGACY_UNDERSTAT_SCRIPT" "$bk/understat-auto-deliver.sh.before"

  if [ -d "$LEGACY_ESPN_DEPLOY/state" ]; then
    if [ -e "$LEGACY_ESPN_DEPLOY/state/inflight" ]; then
      echo "ERROR: refusing apply — $LEGACY_ESPN_DEPLOY/state/inflight exists" >&2
      exit 1
    fi
    if [ -f "$LEGACY_ESPN_DEPLOY/state/lock" ]; then
      exec 8>"$LEGACY_ESPN_DEPLOY/state/lock"
      flock -n 8 || { echo "ERROR: refusing apply — legacy ESPN auto_deliver lock is held" >&2; exit 1; }
    fi
    for entry in "$LEGACY_ESPN_DEPLOY/state"/*; do
      [ -e "$entry" ] || continue
      local base
      base=$(basename "$entry")
      [ "$base" = "lock" ] && continue
      if [ ! -e "$ESPN_NEW_STATE/$base" ]; then
        cp -a "$entry" "$ESPN_NEW_STATE/$base"
      fi
    done
    if [ -f "$LEGACY_ESPN_DEPLOY/state/lock" ]; then
      exec 8>&-
    fi
  fi

  accepted_sha=$(cat "$ESPN_NEW_STATE/accepted" 2>/dev/null || true)
  if [[ "$accepted_sha" =~ ^[0-9a-f]{40}$ ]]; then
    materialize_espn_release "$accepted_sha"
  else
    echo "WARN: no valid 40-char accepted SHA in $ESPN_NEW_STATE/accepted" >&2
  fi

  if [ -d "$LEGACY_CLUBELO_DELIVERIES" ]; then
    cp -a -n "$LEGACY_CLUBELO_DELIVERIES"/. "$CLUBELO_NEW_OUT"/
  fi
  if [ -d "$LEGACY_UNDERSTAT_DELIVERIES" ]; then
    cp -a -n "$LEGACY_UNDERSTAT_DELIVERIES"/. "$UNDERSTAT_NEW_OUT"/
  fi

  atomic_install "$REPO/deploy/shared/safe_auto_deliver_guard.py" "$LIBEXEC_DIR/shared/safe_auto_deliver_guard.py" 0755
  atomic_install "$REPO/deploy/espn/safe_auto_deliver_guard.py" "$LIBEXEC_DIR/espn/safe_auto_deliver_guard.py" 0755
  atomic_install "$REPO/deploy/espn/auto_deliver.py" "$LIBEXEC_DIR/espn/auto_deliver.py" 0755
  atomic_install "$REPO/deploy/clubelo/auto_deliver.sh" "$LIBEXEC_DIR/clubelo/auto_deliver.sh" 0755
  atomic_install "$REPO/deploy/understat/auto_deliver.sh" "$LIBEXEC_DIR/understat/auto_deliver.sh" 0755
  atomic_install "$REPO/deploy/watchdog/status_page.py" "$WATCHDOG_DIR/status_page.py" 0755

  printf '%s\n' "$master_sha" | atomic_write "$ESPN_NEW_STATE/approved_target" 0644
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644

  rewrite_crontab < "$bk/crontab.before" > "$bk/crontab.after"
  crontab "$bk/crontab.after"

  echo "APPROVED_ESPN_TARGET=$master_sha"
  echo "APPLY_RESULT=OK"
  echo "NEXT=wait for cron to promote espn-live onto /opt/espn/releases/release-${master_sha}, then run --cleanup-legacy"
}

cleanup_legacy_mode() {
  local mount_src ts bk root refs rc cron_dump
  mount_src=$(read_espn_mount)
  if [[ "$mount_src" != "$ESPN_RELEASES"/release-* ]]; then
    echo "ERROR: refusing cleanup — $ESPN_CONTAINER is not mounted on $ESPN_RELEASES/release-* (got: ${mount_src:-empty})" >&2
    exit 1
  fi
  if [ ! -s "$ESPN_NEW_STATE/accepted" ]; then
    echo "ERROR: refusing cleanup — $ESPN_NEW_STATE/accepted is missing or empty" >&2
    exit 1
  fi
  if [ ! -d "$CLUBELO_NEW_OUT" ] || [ ! -d "$UNDERSTAT_NEW_OUT" ]; then
    echo "ERROR: refusing cleanup — new delivery dirs are missing" >&2
    exit 1
  fi
  cron_dump=$(crontab -l 2>/dev/null || true)
  if printf '%s\n' "$cron_dump" | grep -qE "${OLD_CRON_ESPN}|${OLD_CRON_CLUBELO}|${OLD_CRON_UNDERSTAT}"; then
    echo "ERROR: refusing cleanup — crontab still references legacy auto_deliver path(s)" >&2
    exit 1
  fi

  for root in "$LEGACY_ESPN_GLOB_PARENT"/espn-release-*; do
    [ -d "$root" ] || continue
    set +e
    refs=$(docker ps -a -q --filter "label=espn.release_root=$root" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ]; then
      echo "ERROR: refusing cleanup — docker ps failed (rc=$rc) while checking $root" >&2
      exit 1
    fi
    if [ -n "$refs" ]; then
      echo "ERROR: refusing cleanup — container(s) still reference $root: $refs" >&2
      exit 1
    fi
  done

  if [ -d "$LEGACY_CLUBELO_DELIVERIES" ]; then
    cp -a -n "$LEGACY_CLUBELO_DELIVERIES"/. "$CLUBELO_NEW_OUT"/
  fi
  if [ -d "$LEGACY_UNDERSTAT_DELIVERIES" ]; then
    cp -a -n "$LEGACY_UNDERSTAT_DELIVERIES"/. "$UNDERSTAT_NEW_OUT"/
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave1-legacy-$ts"
  mkdir -p "$bk"
  [ -d "$LEGACY_ESPN_DEPLOY" ] && cp -a "$LEGACY_ESPN_DEPLOY" "$bk/espn-deploy.legacy"
  [ -f "$LEGACY_CLUBELO_SCRIPT" ] && cp -a "$LEGACY_CLUBELO_SCRIPT" "$bk/clubelo-auto-deliver.sh.legacy"
  [ -f "$LEGACY_UNDERSTAT_SCRIPT" ] && cp -a "$LEGACY_UNDERSTAT_SCRIPT" "$bk/understat-auto-deliver.sh.legacy"

  for root in "$LEGACY_ESPN_GLOB_PARENT"/espn-release-*; do
    [ -d "$root" ] || continue
    chmod -R u+w "$root"
    rm -rf "$root"
    echo "REMOVED_LEGACY_RELEASE=$root"
  done
  for path in \
    "$LEGACY_ESPN_DEPLOY" \
    "$LEGACY_CLUBELO_SCRIPT" \
    "$LEGACY_UNDERSTAT_SCRIPT" \
    "$LEGACY_CLUBELO_DELIVERIES" \
    "$LEGACY_UNDERSTAT_DELIVERIES"; do
    if [ -e "$path" ]; then
      rm -rf "$path"
      echo "REMOVED_LEGACY_PATH=$path"
    fi
  done
  echo "LEGACY_BACKUP_DIR=$bk"
  echo "CLEANUP_LEGACY_RESULT=OK"
}

rollback_mode() {
  local bk="$1" new_acc old_acc
  if [ -z "$bk" ] || [ ! -d "$bk" ]; then
    echo "ERROR: rollback requires an existing BACKUP_DIR" >&2
    exit 2
  fi
  [ -f "$bk/crontab.before" ] && crontab "$bk/crontab.before"
  [ -f "$bk/status_page.py.before" ] && atomic_install "$bk/status_page.py.before" "$WATCHDOG_DIR/status_page.py" 0755
  [ -f "$bk/dpf-watchdog-varlib.before" ] && atomic_install "$bk/dpf-watchdog-varlib.before" "$LOGROTATE_FILE" 0644
  [ -f "$bk/clubelo-auto-deliver.sh.before" ] && atomic_install "$bk/clubelo-auto-deliver.sh.before" "$LEGACY_CLUBELO_SCRIPT" 0755
  [ -f "$bk/understat-auto-deliver.sh.before" ] && atomic_install "$bk/understat-auto-deliver.sh.before" "$LEGACY_UNDERSTAT_SCRIPT" 0755
  new_acc=$(cat "$ESPN_NEW_STATE/accepted" 2>/dev/null || true)
  old_acc=$(cat "$LEGACY_ESPN_DEPLOY/state/accepted" 2>/dev/null || true)
  if [ -n "$new_acc" ] && [ "$new_acc" != "$old_acc" ]; then
    echo "WARNING: ESPN accepted differs after rollback (new=$new_acc legacy=${old_acc:-absent}); reconcile $LEGACY_ESPN_DEPLOY/state/accepted before enabling legacy cron" >&2
  fi
  echo "ROLLBACK_RESULT=OK"
}

case "$MODE" in
  --check) check_mode ;;
  --apply) apply_mode ;;
  --cleanup-legacy) cleanup_legacy_mode ;;
  --rollback) rollback_mode "$ROLLBACK_DIR" ;;
  *)
    echo "Usage: $0 [--check | --apply | --cleanup-legacy | --rollback <BACKUP_DIR>]" >&2
    exit 2
    ;;
esac
