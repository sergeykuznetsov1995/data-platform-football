#!/usr/bin/env bash
# Переключение Этапа 3: перевод identity-airflow и sofifa-airflow на разовые systemd-таймеры.
# По умолчанию работает строго в режиме проверки (--check, read-only).
# --apply и --rollback — только с явного разрешения владельца.
#
# Использование:
#   stage3_timers_cutover.sh [--check|--apply|--rollback] [--contour all|identity|sofifa]
set -euo pipefail

MODE="--check"
CONTOUR="all"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --check|--apply|--rollback) MODE="$1"; shift ;;
    --contour)
      [ "$#" -ge 2 ] || { echo "missing value for --contour" >&2; exit 2; }
      CONTOUR="$2"; shift 2 ;;
    *)
      echo "Usage: $0 [--check|--apply|--rollback] [--contour all|identity|sofifa]" >&2
      exit 2 ;;
  esac
done
case "$CONTOUR" in all|identity|sofifa) ;; *) echo "invalid --contour: $CONTOUR" >&2; exit 2 ;; esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${DPF_REPO:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
WATCHDOG_DST="${WATCHDOG_DST:-/root/watchdog}"
SYSTEMD_DIR="${SYSTEMD_DIR:-/etc/systemd/system}"
IDENTITY_ENV="${IDENTITY_ENV_FILE:-/etc/data-platform/identity.env}"
SOFIFA_ENV="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
IDENTITY_RELEASES="${IDENTITY_RELEASES_DIR:-/opt/dpf/identity-releases}"
SOFIFA_RELEASES="${SOFIFA_RELEASES_DIR:-/opt/sofifa/releases}"
IDENTITY_RUNTIME="${IDENTITY_RUNTIME_DIR:-/var/lib/dpf/identity}"
SOFIFA_RUNTIME="${SOFIFA_RUNTIME_DIR:-/var/lib/dpf/sofifa}"
BACKUP_DIR="${STATE_WD:-/var/lib/dpf/watchdog}/backups/stage3-$(date -u +%Y%m%dT%H%M%SZ)"

do_identity=0; do_sofifa=0
if [ "$CONTOUR" = "all" ] || [ "$CONTOUR" = "identity" ]; then do_identity=1; fi
if [ "$CONTOUR" = "all" ] || [ "$CONTOUR" = "sofifa" ]; then do_sofifa=1; fi

echo "=== stage3_timers_cutover.sh mode=$MODE contour=$CONTOUR ==="

check_file() {
  local f="$1"
  [ -f "$f" ] || { echo "MISSING required file: $f" >&2; exit 1; }
  echo "OK file: $f"
}

check_running_dag_runs() {
  local metadb="$1"
  if ! docker inspect -f '{{.State.Running}}' "$metadb" 2>/dev/null | grep -q '^true$'; then
    echo "INFO $metadb not running (active_runs=0)"
    return 0
  fi
  local active
  active="$(docker exec "$metadb" psql -U airflow -d airflow -tAc \
    "SELECT count(*) FROM dag_run WHERE state IN ('running','queued');" 2>/dev/null | tr -d '[:space:]' || echo "ERR")"
  if [ "$active" = "ERR" ]; then
    echo "WARN $metadb query failed"
    return 1
  fi
  echo "INFO $metadb active_or_queued_dag_runs=$active"
  [ "$active" = "0" ] || return 4
}

print_recent_runs() {
  local metadb="$1"
  if ! docker inspect -f '{{.State.Running}}' "$metadb" 2>/dev/null | grep -q '^true$'; then
    return 0
  fi
  docker exec "$metadb" psql -U airflow -d airflow -tAc \
    "SELECT dag_id || '|' || state || '|' || coalesce(to_char(start_date,'YYYY-MM-DD HH24:MI'),'-') FROM dag_run ORDER BY start_date DESC LIMIT 5;" 2>/dev/null || true
}

unit_status() {
  local unit="$1"
  if command -v systemctl >/dev/null 2>&1; then
    systemctl is-enabled "$unit" 2>/dev/null || true
  else
    echo "no-systemctl"
  fi
}

export_release_from_repo() {
  local dst_root="$1" sha8 target tmp
  sha8="$(git -C "$REPO" rev-parse --short=8 HEAD)"
  target="$dst_root/release-${sha8}"
  if [ -d "$target" ]; then
    echo "INFO release already exists: $target"
    echo "$target"
    return 0
  fi
  mkdir -p "$dst_root"
  tmp="$(mktemp -d "$dst_root/.stage3-export.XXXXXX")"
  chmod 0755 "$tmp"
  git -C "$REPO" archive HEAD | tar -xf - -C "$tmp"
  chmod -R a+rX "$tmp"
  mv "$tmp" "$target"
  echo "$target"
}

atomic_symlink() {
  local target="$1" link_path="$2" tmp
  tmp="${link_path}.tmp.$$"
  ln -sfn "$target" "$tmp"
  mv -Tf "$tmp" "$link_path"
}

copy_watchdog_atomic() {
  local name="$1"
  if [ -f "$WATCHDOG_DST/$name" ]; then
    cp -p "$WATCHDOG_DST/$name" "$BACKUP_DIR/$name.before"
  fi
  cp "$REPO/deploy/watchdog/$name" "$WATCHDOG_DST/.$name.tmp.$$"
  chmod 0755 "$WATCHDOG_DST/.$name.tmp.$$"
  mv -f "$WATCHDOG_DST/.$name.tmp.$$" "$WATCHDOG_DST/$name"
  echo "UPDATED: $WATCHDOG_DST/$name"
}

if [ "$MODE" = "--check" ]; then
  if [ "$do_identity" = "1" ]; then
    for f in oneshot.compose.yaml run_oneshot.sh dpf-identity-daily.service dpf-identity-daily.timer; do
      check_file "$REPO/deploy/identity/$f"
    done
    [ -r "$IDENTITY_ENV" ] && echo "OK env present: $IDENTITY_ENV" || echo "MISSING env: $IDENTITY_ENV"
    echo "INFO dpf-identity-daily.timer enabled_state=$(unit_status dpf-identity-daily.timer)"
    check_running_dag_runs identity-airflow-metadb || true
    echo "--- identity recent dag_runs ---"
    print_recent_runs identity-airflow-metadb
  fi
  if [ "$do_sofifa" = "1" ]; then
    for f in oneshot.compose.yaml run_oneshot.sh dpf-sofifa-collect.service dpf-sofifa-collect.timer; do
      check_file "$REPO/deploy/sofifa/$f"
    done
    [ -r "$SOFIFA_ENV" ] && echo "OK env present: $SOFIFA_ENV" || echo "MISSING env: $SOFIFA_ENV"
    echo "INFO dpf-sofifa-collect.timer enabled_state=$(unit_status dpf-sofifa-collect.timer)"
    check_running_dag_runs sofifa-airflow-metadb || true
    echo "--- sofifa recent dag_runs ---"
    print_recent_runs sofifa-airflow-metadb
  fi
  check_file "$REPO/deploy/watchdog/pin_cpus.sh"
  check_file "$REPO/deploy/watchdog/status_page.py"
  echo "DRY-RUN complete. No containers, systemd units, /opt releases, or watchdog files were changed."
  exit 0
fi

if [ "$MODE" = "--rollback" ]; then
  if [ "$do_identity" = "1" ]; then
    systemctl disable --now dpf-identity-daily.timer 2>/dev/null || true
    docker start identity-airflow-metadb identity-airflow-scheduler
    echo "ROLLBACK identity: timer disabled, 24/7 metadb+scheduler started"
  fi
  if [ "$do_sofifa" = "1" ]; then
    systemctl disable --now dpf-sofifa-collect.timer 2>/dev/null || true
    docker start sofifa-airflow-metadb sofifa-airflow-scheduler
    echo "ROLLBACK sofifa: timer disabled, 24/7 metadb+scheduler started"
  fi
  exit 0
fi

# --apply path (explicit owner approval required)
mkdir -p "$BACKUP_DIR"

if [ "$do_identity" = "1" ]; then
  check_running_dag_runs identity-airflow-metadb || { echo "ABORT: identity contour busy or unreachable" >&2; exit 4; }
  if [ -e "$IDENTITY_RUNTIME/state/oneshot.lock" ]; then
    flock -n "$IDENTITY_RUNTIME/state/oneshot.lock" true || { echo "ABORT: identity oneshot.lock busy" >&2; exit 4; }
  fi
fi
if [ "$do_sofifa" = "1" ]; then
  check_running_dag_runs sofifa-airflow-metadb || { echo "ABORT: sofifa contour busy or unreachable" >&2; exit 4; }
  if [ -e "$SOFIFA_RUNTIME/deploy.lock" ]; then
    flock -n "$SOFIFA_RUNTIME/deploy.lock" true || { echo "ABORT: sofifa deploy.lock busy" >&2; exit 4; }
  fi
fi

if [ "$do_identity" = "1" ]; then
  [ -L "$IDENTITY_RELEASES/current" ] && readlink -f "$IDENTITY_RELEASES/current" > "$BACKUP_DIR/identity-current.before" || true
  ID_REL="$(export_release_from_repo "$IDENTITY_RELEASES" | tail -n 1)"
  atomic_symlink "$ID_REL" "$IDENTITY_RELEASES/current"
  echo "IDENTITY release pinned: $IDENTITY_RELEASES/current -> $ID_REL"

  IDENTITY_ENV_FILE="$IDENTITY_ENV" \
    bash "$ID_REL/deploy/identity/run_oneshot.sh" --preflight-only --dry-run --skip-window-check --skip-trino-check

  cp "$ID_REL/deploy/identity/dpf-identity-daily.service" "$SYSTEMD_DIR/dpf-identity-daily.service"
  cp "$ID_REL/deploy/identity/dpf-identity-daily.timer" "$SYSTEMD_DIR/dpf-identity-daily.timer"
  chmod 0644 "$SYSTEMD_DIR/dpf-identity-daily.service" "$SYSTEMD_DIR/dpf-identity-daily.timer"
  systemctl daemon-reload
  docker stop identity-airflow-scheduler identity-airflow-metadb
  systemctl enable --now dpf-identity-daily.timer
  echo "IDENTITY cutover complete (timer enabled, legacy containers stopped and preserved for rollback)"
fi

if [ "$do_sofifa" = "1" ]; then
  [ -L "$SOFIFA_RELEASES/current" ] && readlink -f "$SOFIFA_RELEASES/current" > "$BACKUP_DIR/sofifa-current.before" || true
  cp -p "$SOFIFA_ENV" "$BACKUP_DIR/sofifa.env.before"
  SF_REL="$(export_release_from_repo "$SOFIFA_RELEASES" | tail -n 1)"
  atomic_symlink "$SF_REL" "$SOFIFA_RELEASES/current"
  bash -c '. "$1/deploy/sofifa/env.sh"; sofifa_set_env_var "$2" SOFIFA_RELEASE_ROOT "$3"' _ "$SF_REL" "$SOFIFA_ENV" "$SF_REL"
  echo "SOFIFA release pinned: $SOFIFA_RELEASES/current -> $SF_REL"

  SOFIFA_ENV_FILE="$SOFIFA_ENV" \
    bash "$SF_REL/deploy/sofifa/run_oneshot.sh" --dry-run

  cp "$SF_REL/deploy/sofifa/dpf-sofifa-collect.service" "$SYSTEMD_DIR/dpf-sofifa-collect.service"
  cp "$SF_REL/deploy/sofifa/dpf-sofifa-collect.timer" "$SYSTEMD_DIR/dpf-sofifa-collect.timer"
  chmod 0644 "$SYSTEMD_DIR/dpf-sofifa-collect.service" "$SYSTEMD_DIR/dpf-sofifa-collect.timer"
  systemctl daemon-reload
  docker stop sofifa-airflow-scheduler sofifa-airflow-metadb
  # SoFIFA timer MUST stay disabled until owner approves Wave 4.1 schedule!
  systemctl disable --now dpf-sofifa-collect.timer 2>/dev/null || true
  echo "SOFIFA cutover complete (timer installed & DISABLED, legacy containers stopped and preserved for rollback)"
fi

copy_watchdog_atomic pin_cpus.sh
copy_watchdog_atomic status_page.py
echo "APPLY complete. Backups saved in $BACKUP_DIR"
