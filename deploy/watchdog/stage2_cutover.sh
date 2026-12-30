#!/usr/bin/env bash
# Переключение Этапа 2 (отвязка живых служб и cron от .local/ + гибкие веса CPU без рестарта).
# По умолчанию работает строго в режиме проверки (--check). --apply — только с разрешения владельца.
set -euo pipefail

mode="${1:---check}"
case "$mode" in
  --check|--apply) ;;
  *) echo "Usage: $0 [--check|--apply]" >&2; exit 2 ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${DPF_REPO:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
LOCAL_REPO="${DPF_LOCAL_REPO:-/root/data-platform-football}"
WATCHDOG_SRC="$REPO/deploy/watchdog"
WATCHDOG_DST="${WATCHDOG_DST:-/root/watchdog}"
STATE_WD="${STATE_WD:-/var/lib/dpf/watchdog}"
STATE_SS="${STATE_SS:-/var/lib/dpf/sofascore/pipeline-watchdog}"
LOGROTATE_DIR="${LOGROTATE_DIR:-/etc/logrotate.d}"
LOGROTATE_FILE="$LOGROTATE_DIR/dpf-watchdog-varlib"
BACKUP_DIR="$STATE_WD/backups/$(date -u +%Y%m%dT%H%M%SZ)"

SRC_1892_STATE="$LOCAL_REPO/.local/tasks/1892/state"
SRC_2278_RECEIPT="$LOCAL_REPO/.local/tasks/2278-understat-recovery/api-receipt.json"
SRC_SS_WD="$LOCAL_REPO/.local/runtime/sofascore-pipeline-watchdog"

echo "=== stage2_cutover.sh mode=$mode ==="

for req in "$WATCHDOG_SRC/pin_cpus.sh" "$WATCHDOG_SRC/night_runner.sh" "$WATCHDOG_SRC/status_page.py"; do
  [ -f "$req" ] || { echo "MISSING source: $req" >&2; exit 1; }
  echo "OK src: $req"
done

copy_if_missing_atomic() {
  local src="$1" dst="$2" tmp
  [ -f "$src" ] || return 0
  if [ -e "$dst" ]; then
    echo "SKIP existing state (idempotent): $dst"
    return 0
  fi
  mkdir -p "$(dirname "$dst")"
  tmp="$(dirname "$dst")/.$(basename "$dst").tmp.$$"
  cp -p "$src" "$tmp"
  mv -f "$tmp" "$dst"
  echo "MIGRATED: $src -> $dst"
}

echo "--- State files to migrate into /var/lib/dpf (skipping existing destinations) ---"
for p in "$SRC_1892_STATE" "$SRC_2278_RECEIPT" "$SRC_SS_WD/pauses.json" "$SRC_SS_WD/state.json"; do
  if [ -e "$p" ]; then echo "PRESENT: $p"; else echo "ABSENT (skip): $p"; fi
done

echo "--- Logrotate drop-in ---"
echo "TARGET: $LOGROTATE_FILE"

echo "--- Crontab lines referencing .local/ ---"
crontab -l 2>/dev/null | grep '\.local/' || echo "NONE"

echo "--- Proposed CPU weight changes (read-only) ---"
bash "$WATCHDOG_SRC/pin_cpus.sh" --check

if [ "$mode" = "--check" ]; then
  echo "DRY-RUN complete. No host files, crontab, logrotate, or containers were changed."
  exit 0
fi

# --apply path (explicit owner approval required)
mkdir -p "$STATE_WD/night-runner" "$STATE_SS" "$BACKUP_DIR" "$LOGROTATE_DIR"

if [ -d "$SRC_1892_STATE" ]; then
  for src_file in "$SRC_1892_STATE"/*; do
    [ -f "$src_file" ] || continue
    copy_if_missing_atomic "$src_file" "$STATE_WD/night-runner/$(basename "$src_file")"
  done
fi
copy_if_missing_atomic "$SRC_2278_RECEIPT" "$STATE_WD/understat-2278-api-receipt.json"
for f in pauses.json state.json; do
  copy_if_missing_atomic "$SRC_SS_WD/$f" "$STATE_SS/$f"
done

for f in pin_cpus.sh night_runner.sh status_page.py; do
  if [ -f "$WATCHDOG_DST/$f" ]; then
    cp -p "$WATCHDOG_DST/$f" "$BACKUP_DIR/$f.before"
  fi
  cp "$WATCHDOG_SRC/$f" "$WATCHDOG_DST/.$f.tmp.$$"
  chmod 0755 "$WATCHDOG_DST/.$f.tmp.$$"
  mv -f "$WATCHDOG_DST/.$f.tmp.$$" "$WATCHDOG_DST/$f"
done

cat > "$LOGROTATE_DIR/.dpf-watchdog-varlib.tmp.$$" <<EOF
$STATE_WD/*.log
$STATE_SS/watchdog.log {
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
chmod 0644 "$LOGROTATE_DIR/.dpf-watchdog-varlib.tmp.$$"
mv -f "$LOGROTATE_DIR/.dpf-watchdog-varlib.tmp.$$" "$LOGROTATE_FILE"

crontab -l > "$BACKUP_DIR/crontab.before"
python3 - "$BACKUP_DIR/crontab.before" "$BACKUP_DIR/crontab.after" "$WATCHDOG_DST" "$STATE_SS" "$LOCAL_REPO" <<'PY'
import sys
src, dst, wd_dst, ss_dir, local_repo = sys.argv[1:6]
with open(src, encoding="utf-8") as f:
    text = f.read()
text = text.replace(
    f"{local_repo}/.local/tasks/1892/night_runner.sh",
    f"{wd_dst}/night_runner.sh",
)
text = text.replace(
    f"{local_repo}/.local/runtime/sofascore-pipeline-watchdog",
    ss_dir,
)
with open(dst, "w", encoding="utf-8") as f:
    f.write(text)
PY
crontab "$BACKUP_DIR/crontab.after"

bash "$WATCHDOG_DST/pin_cpus.sh" --weights
echo "APPLY complete. Backups saved in $BACKUP_DIR"
