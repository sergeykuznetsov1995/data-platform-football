#!/usr/bin/env bash
# One-shot runner for iceberg.identity.* (replaces 24/7 identity-airflow-scheduler + metadb).
# Executes the exact 3 steps of dag_identity_daily.py (preflight -> run -> sync-views)
# inside an ephemeral container and writes an atomic status receipt for /status/.
#
# Exit codes: 0 success, 2 bad args/prereqs, 4 lock busy, other = runner exit code.
set -euo pipefail

ENV_FILE="${IDENTITY_ENV_FILE:-/etc/data-platform/identity.env}"
RUN_ID=""
DRY_RUN=0
PREFLIGHT_ONLY=0
SKIP_WINDOW_CHECK=0
SKIP_TRINO_CHECK=0
SKIP_VIEWS=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --run-id)
      [ "$#" -ge 2 ] || { echo "missing value for --run-id" >&2; exit 2; }
      RUN_ID="$2"
      shift 2
      ;;
    --dry-run) DRY_RUN=1; shift ;;
    --preflight-only) PREFLIGHT_ONLY=1; shift ;;
    --skip-window-check) SKIP_WINDOW_CHECK=1; shift ;;
    --skip-trino-check) SKIP_TRINO_CHECK=1; shift ;;
    --skip-views) SKIP_VIEWS=1; shift ;;
    *)
      echo "Usage: $0 [--run-id ID] [--dry-run] [--preflight-only] [--skip-window-check] [--skip-trino-check] [--skip-views]" >&2
      exit 2
      ;;
  esac
done

# Strict line-by-line reader: extracts ONLY non-secret paths (never source / set -a).
read_env_key() {
  local file="$1" target="$2" line key value result=""
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    case "$line" in ''|'#'*) continue ;; esac
    case "$line" in *=*) ;; *) continue ;; esac
    key=${line%%=*}
    if [ "$key" = "$target" ]; then
      value=${line#*=}
      case "$value" in
        \'*\') value=${value#\'}; value=${value%\'} ;;
        \"*\") value=${value#\"}; value=${value%\"}; value=${value//\\\"/\"}; value=${value//\\\\/\\} ;;
      esac
      result="$value"
    fi
  done < "$file"
  printf '%s' "$result"
}

[ -r "$ENV_FILE" ] || { echo "missing readable env file: $ENV_FILE" >&2; exit 2; }

IDENTITY_RELEASE_ROOT="${IDENTITY_RELEASE_ROOT_OVERRIDE:-$(read_env_key "$ENV_FILE" IDENTITY_RELEASE_ROOT)}"
IDENTITY_RUNTIME_DIR="$(read_env_key "$ENV_FILE" IDENTITY_RUNTIME_DIR)"
[ -n "$IDENTITY_RELEASE_ROOT" ] || { echo "IDENTITY_RELEASE_ROOT not set in $ENV_FILE" >&2; exit 2; }
[ -n "$IDENTITY_RUNTIME_DIR" ] || { echo "IDENTITY_RUNTIME_DIR not set in $ENV_FILE" >&2; exit 2; }

COMPOSE_FILE="$IDENTITY_RELEASE_ROOT/deploy/identity/oneshot.compose.yaml"
[ -f "$COMPOSE_FILE" ] || { echo "missing compose file: $COMPOSE_FILE" >&2; exit 2; }

for sub in logs state spill human_backup monitoring slices; do
  [ -d "$IDENTITY_RUNTIME_DIR/$sub" ] && [ ! -L "$IDENTITY_RUNTIME_DIR/$sub" ] \
    || { echo "missing runtime dir: $IDENTITY_RUNTIME_DIR/$sub" >&2; exit 2; }
done

LOCK_FILE="$IDENTITY_RUNTIME_DIR/state/oneshot.lock"
if [ -L "$LOCK_FILE" ] || { [ -e "$LOCK_FILE" ] && [ ! -f "$LOCK_FILE" ]; }; then
  echo "identity oneshot lock is not a regular file ($LOCK_FILE)" >&2
  exit 2
fi
exec 9>>"$LOCK_FILE"
if ! flock -n 9; then
  echo "identity oneshot lock is busy ($LOCK_FILE)" >&2
  exit 4
fi

if [ -z "$RUN_ID" ]; then
  if [ "$DRY_RUN" = "1" ] || [ "$PREFLIGHT_ONLY" = "1" ]; then
    RUN_ID="dryrun_$(date -u +%Y%m%dT%H%M%SZ)"
  else
    RUN_ID="timer_$(date -u +%Y%m%dT%H%M%SZ)"
  fi
fi

# Strict RUN_ID validation prevents path traversal and shell injection.
if ! [[ "$RUN_ID" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$ ]] || [[ "$RUN_ID" == *".."* ]]; then
  echo "invalid --run-id: $RUN_ID (allowed: [A-Za-z0-9_.-], no '..')" >&2
  exit 2
fi

LOG_FILE="$IDENTITY_RUNTIME_DIR/logs/oneshot-${RUN_ID}.log"
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
T0="$(date +%s)"

PRE_ARGS="preflight"
RUN_ARGS='run --run-id "$1"'
VIEWS_ARGS="sync-views"
if [ "$SKIP_WINDOW_CHECK" = "1" ]; then
  PRE_ARGS="$PRE_ARGS --skip-window-check"
else
  RUN_ARGS="$RUN_ARGS --enforce-window"
fi
if [ "$SKIP_TRINO_CHECK" = "1" ]; then
  PRE_ARGS="$PRE_ARGS --skip-trino-check"
fi
if [ "$DRY_RUN" = "1" ]; then
  PRE_ARGS="$PRE_ARGS --dry-run"
  RUN_ARGS="$RUN_ARGS --dry-run"
  VIEWS_ARGS="$VIEWS_ARGS --dry-run"
fi

STEP_CMD="echo '[identity-oneshot] step=preflight'; /opt/identity-runner-venv/bin/python -m identity.daily_runner $PRE_ARGS"
if [ "$PREFLIGHT_ONLY" != "1" ]; then
  STEP_CMD="$STEP_CMD; echo '[identity-oneshot] step=run'; /opt/identity-runner-venv/bin/python -m identity.daily_runner $RUN_ARGS"
  if [ "$SKIP_VIEWS" != "1" ]; then
    STEP_CMD="$STEP_CMD; echo '[identity-oneshot] step=sync-views'; /opt/identity-runner-venv/bin/python -m identity.daily_runner $VIEWS_ARGS"
  fi
fi

set +e
IDENTITY_RELEASE_ROOT="$IDENTITY_RELEASE_ROOT" \
docker compose -p identity-oneshot \
  --project-directory "$IDENTITY_RELEASE_ROOT" \
  --env-file "$ENV_FILE" \
  -f "$COMPOSE_FILE" \
  run --rm --no-deps identity-runner /bin/bash -ceu "$STEP_CMD" _ "$RUN_ID" >"$LOG_FILE" 2>&1 9>&-
RC=$?
set -e

FINISHED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
DUR=$(( $(date +%s) - T0 ))
STATUS="failed"
FAILED_STEP=""
if [ "$RC" -eq 0 ]; then
  STATUS="success"
else
  FAILED_STEP="$(grep -oE '^\[identity-oneshot\] step=[a-z-]+$' "$LOG_FILE" 2>/dev/null | tail -n 1 | cut -d= -f2 || true)"
fi

if [ "$DRY_RUN" = "1" ] || [ "$PREFLIGHT_ONLY" = "1" ]; then
  RECEIPT_PATH="$IDENTITY_RUNTIME_DIR/monitoring/timer_last_dryrun.json"
else
  RECEIPT_PATH="$IDENTITY_RUNTIME_DIR/monitoring/timer_last.json"
fi

python3 - "$RECEIPT_PATH" "$RUN_ID" "$STATUS" "$RC" "$FAILED_STEP" "$STARTED_AT" "$FINISHED_AT" "$DUR" "$IDENTITY_RELEASE_ROOT" "$LOG_FILE" <<'PY'
import json
import os
import sys
import tempfile

path, run_id, status, rc, failed_step, started_at, finished_at, dur, release_root, log_file = sys.argv[1:11]
payload = {
    "contour": "identity",
    "run_id": run_id,
    "status": status,
    "rc": int(rc),
    "failed_step": failed_step,
    "started_at_utc": started_at,
    "finished_at_utc": finished_at,
    "duration_sec": int(dur),
    "release_root": release_root,
    "log_file": log_file,
}
parent = os.path.dirname(path)
os.makedirs(parent, exist_ok=True)
fd, tmp = tempfile.mkstemp(dir=parent, prefix=".timer_last.")
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
except Exception:
    try:
        os.unlink(tmp)
    except OSError:
        pass
    raise
PY

# Keep at least 10 newest oneshot logs; remove older than 30 days.
python3 - "$IDENTITY_RUNTIME_DIR/logs" <<'PY'
import os
import sys
import time

log_dir = sys.argv[1]
cutoff = time.time() - 30 * 86400
entries = []
for name in os.listdir(log_dir):
    if name.startswith("oneshot-") and name.endswith(".log"):
        full = os.path.join(log_dir, name)
        if os.path.isfile(full):
            entries.append((os.path.getmtime(full), full))
entries.sort(reverse=True)
for mtime, full in entries[10:]:
    if mtime < cutoff:
        try:
            os.unlink(full)
        except OSError:
            pass
PY

exit "$RC"
