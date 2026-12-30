#!/usr/bin/env bash
# One-shot runner for SoFIFA v2 Bronze (replaces 24/7 sofifa-airflow-scheduler + metadb).
# Zero-Trino & Zero-Proxy invariants match airflow.compose.yaml; fail-closed receipt
# validation matches validate_sofifa_v2_receipt in dags/dag_ingest_sofifa_v2.py.
#
# Exit codes: 0 success, 2 bad args/prereqs, 4 deploy lock busy, other = failure.
set -euo pipefail

ENV_FILE="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
# shellcheck source=deploy/sofifa/env.sh
. "$(dirname "$0")/env.sh"
sofifa_load_env "$ENV_FILE" || exit 2
: "${SOFIFA_RELEASE_ROOT:?}" "${SOFIFA_RUNTIME_DIR:?}" "${SOFIFA_PLATFORM_ENV_FILE:?}"

ACTION="collect"
CADENCE="list"
ROSTER_MODE="current"
ROSTER_ID=""
LEAGUE_IDS=""
INCLUDE_CHANGELOGS="true"
INCLUDE_PLAYER_CARDS="false"
VERIFY_PARITY="true"
RUN_ID=""
DRY_RUN=0

require_val() {
  local opt="$1" count="$2"
  [ "$count" -ge 2 ] || { echo "missing value for $opt" >&2; exit 2; }
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --action) require_val "$1" "$#"; ACTION="$2"; shift 2 ;;
    --cadence) require_val "$1" "$#"; CADENCE="$2"; shift 2 ;;
    --roster-mode) require_val "$1" "$#"; ROSTER_MODE="$2"; shift 2 ;;
    --roster-id) require_val "$1" "$#"; ROSTER_ID="$2"; shift 2 ;;
    --league-ids) require_val "$1" "$#"; LEAGUE_IDS="$2"; shift 2 ;;
    --include-changelogs) require_val "$1" "$#"; INCLUDE_CHANGELOGS="$2"; shift 2 ;;
    --include-player-cards) require_val "$1" "$#"; INCLUDE_PLAYER_CARDS="$2"; shift 2 ;;
    --verify-parity) require_val "$1" "$#"; VERIFY_PARITY="$2"; shift 2 ;;
    --run-id) require_val "$1" "$#"; RUN_ID="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *)
      echo "Usage: $0 [--action collect|replay|verify-parity] [--cadence list|deep|full] [--roster-mode current|history|all] [--roster-id ID] [--league-ids CSV] [--include-changelogs true|false] [--include-player-cards true|false] [--verify-parity true|false] [--run-id ID] [--dry-run]" >&2
      exit 2
      ;;
  esac
done

case "$ACTION" in collect|replay|verify-parity) ;; *) echo "invalid --action: $ACTION" >&2; exit 2 ;; esac
case "$CADENCE" in list|deep|full) ;; *) echo "invalid --cadence: $CADENCE" >&2; exit 2 ;; esac
case "$ROSTER_MODE" in current|history|all) ;; *) echo "invalid --roster-mode: $ROSTER_MODE" >&2; exit 2 ;; esac

RELEASE_ROOT="${SOFIFA_RELEASE_ROOT_OVERRIDE:-$SOFIFA_RELEASE_ROOT}"
COMPOSE_FILE="$RELEASE_ROOT/deploy/sofifa/oneshot.compose.yaml"
[ -f "$COMPOSE_FILE" ] || { echo "missing compose file: $COMPOSE_FILE" >&2; exit 2; }
[ -r "$SOFIFA_PLATFORM_ENV_FILE" ] || { echo "missing platform env file: $SOFIFA_PLATFORM_ENV_FILE" >&2; exit 2; }
for sub in logs raw checkpoints; do
  [ -d "$SOFIFA_RUNTIME_DIR/$sub" ] && [ ! -L "$SOFIFA_RUNTIME_DIR/$sub" ] \
    || { echo "missing runtime dir: $SOFIFA_RUNTIME_DIR/$sub" >&2; exit 2; }
done

lock_rc=0
sofifa_take_deploy_lock 8 || lock_rc=$?
[ "$lock_rc" = 2 ] && exit 2
if [ "$lock_rc" = 1 ]; then
  echo "sofifa lock is busy ($SOFIFA_DEPLOY_LOCK)" >&2
  exit 4
fi

if [ -z "$RUN_ID" ]; then
  if [ "$DRY_RUN" = "1" ]; then
    RUN_ID="dryrun_$(date -u +%Y%m%dT%H%M%SZ)"
  else
    RUN_ID="timer_$(date -u +%Y%m%dT%H%M%SZ)"
  fi
fi

# Strict RUN_ID validation prevents path traversal (incl. rm -f on HOST_RECEIPT).
if ! [[ "$RUN_ID" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$ ]] || [[ "$RUN_ID" == *".."* ]]; then
  echo "invalid --run-id: $RUN_ID (allowed: [A-Za-z0-9_.-], no '..')" >&2
  exit 2
fi

LOG_FILE="$SOFIFA_RUNTIME_DIR/logs/oneshot-${RUN_ID}.log"
CONTAINER_RECEIPT="/opt/airflow/logs/receipt-${RUN_ID}.json"
HOST_RECEIPT="$SOFIFA_RUNTIME_DIR/logs/receipt-${RUN_ID}.json"
rm -f "$HOST_RECEIPT"

SCRAPER_ARGS=(
  /usr/local/bin/python /opt/airflow/dags/scripts/run_sofifa_v2_scraper.py
  --action "$ACTION"
  --cadence "$CADENCE"
  --roster-mode "$ROSTER_MODE"
  --roster-id "$ROSTER_ID"
  --league-ids "$LEAGUE_IDS"
  --include-changelogs "$INCLUDE_CHANGELOGS"
  --include-player-cards "$INCLUDE_PLAYER_CARDS"
  --verify-parity "$VERIFY_PARITY"
  --run-id "$RUN_ID"
  --output "$CONTAINER_RECEIPT"
)
if [ "$DRY_RUN" = "1" ]; then
  SCRAPER_ARGS+=(--dry-run)
fi

STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
T0="$(date +%s)"

set +e
SOFIFA_RELEASE_ROOT="$RELEASE_ROOT" \
docker compose -p sofifa-oneshot \
  -f "$COMPOSE_FILE" \
  --project-directory "$RELEASE_ROOT" \
  --env-file "$SOFIFA_PLATFORM_ENV_FILE" \
  --env-file "$ENV_FILE" \
  run --rm --no-deps sofifa-runner "${SCRAPER_ARGS[@]}" >"$LOG_FILE" 2>&1 8>&-
RC=$?
set -e

VALIDATION_ERR=""
if [ "$RC" -eq 0 ]; then
  set +e
  VALIDATION_ERR="$(python3 - "$HOST_RECEIPT" "$ACTION" "$CADENCE" 2>&1 <<'PY'
import json
import sys

path, expected_action, expected_cadence = sys.argv[1:4]
with open(path, encoding="utf-8") as fh:
    receipt = json.load(fh)
if not isinstance(receipt, dict):
    raise SystemExit("receipt must be a JSON object")
status = receipt.get("status")
failed = int(receipt.get("failed") or 0)
errors = list(receipt.get("errors") or [])
if status not in {"success", "skipped", "dry_run"}:
    raise SystemExit(f"bad status={status!r}, errors={errors}")
if failed > 0 or errors:
    raise SystemExit(f"failed={failed}, errors={errors}")
if status not in {"skipped", "dry_run"}:
    raw_action = receipt.get("action")
    if raw_action is not None and str(raw_action) != expected_action:
        raise SystemExit(f"action mismatch: expected {expected_action!r}, got {raw_action!r}")
    action = str(raw_action or expected_action)
    cadence = str(receipt.get("cadence") or expected_cadence)
    tables_rows = dict(receipt.get("tables_rows") or {})
    raw_saved = int(receipt.get("raw_saved") or 0)
    committed = int(receipt.get("committed_snapshots") or 0)
    skipped = int(receipt.get("skipped_idempotent_commits") or 0)
    if action == "collect" and raw_saved <= 0 and committed <= 0 and skipped <= 0:
        raise SystemExit("collect saved 0 raw pages and committed 0 batches")
    if action in {"collect", "replay"}:
        mandatory = ("sofifa_roster", "sofifa_league", "sofifa_player") if cadence in {"list", "full"} else ("sofifa_league", "sofifa_team")
        missing = [t for t in mandatory if int(tables_rows.get(t) or 0) <= 0]
        if missing:
            raise SystemExit(f"missing rows in mandatory tables: {missing}")
    if receipt.get("verify_parity_requested", True) and not receipt.get("replay_parity_verified"):
        raise SystemExit("missing verified raw-to-Bronze replay parity")
PY
)"
  VAL_RC=$?
  set -e
  if [ "$VAL_RC" -ne 0 ]; then
    RC=6
    echo "[sofifa-oneshot] receipt validation failed: $VALIDATION_ERR" >>"$LOG_FILE"
  fi
fi

FINISHED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
DUR=$(( $(date +%s) - T0 ))
STATUS="failed"
[ "$RC" -eq 0 ] && STATUS="success"

if [ "$DRY_RUN" = "1" ]; then
  TIMER_RECEIPT="$SOFIFA_RUNTIME_DIR/logs/timer_last_dryrun.json"
else
  TIMER_RECEIPT="$SOFIFA_RUNTIME_DIR/logs/timer_last.json"
fi

python3 - "$TIMER_RECEIPT" "$RUN_ID" "$ACTION" "$CADENCE" "$STATUS" "$RC" "$STARTED_AT" "$FINISHED_AT" "$DUR" "$HOST_RECEIPT" "$LOG_FILE" "$VALIDATION_ERR" <<'PY'
import json
import os
import sys
import tempfile

path, run_id, action, cadence, status, rc, started_at, finished_at, dur, receipt_file, log_file, val_err = sys.argv[1:13]
payload = {
    "contour": "sofifa",
    "run_id": run_id,
    "action": action,
    "cadence": cadence,
    "status": status,
    "rc": int(rc),
    "started_at_utc": started_at,
    "finished_at_utc": finished_at,
    "duration_sec": int(dur),
    "receipt_file": receipt_file,
    "log_file": log_file,
    "validation_error": val_err,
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
python3 - "$SOFIFA_RUNTIME_DIR/logs" <<'PY'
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
