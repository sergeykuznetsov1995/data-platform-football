#!/usr/bin/env bash
# Переключение Этапа 2 (отвязка живых служб и cron от .local/ + гибкие веса CPU без рестарта).
# По умолчанию работает строго в режиме проверки (--check). --apply — только с разрешения владельца.
set -euo pipefail

mode="${1:---check}"
case "$mode" in
  --check|--apply) ;;
  *) echo "Usage: $0 [--check|--apply]" >&2; exit 2 ;;
esac

REPO="${DPF_REPO:-/root/data-platform-football}"
LOCAL_REPO="${DPF_LOCAL_REPO:-/root/data-platform-football}"
WATCHDOG_SRC="$REPO/deploy/watchdog"
WATCHDOG_DST="${WATCHDOG_DST:-/root/watchdog}"
STATE_WD="${STATE_WD:-/var/lib/dpf/watchdog}"
STATE_SS="${STATE_SS:-/var/lib/dpf/sofascore/pipeline-watchdog}"
BACKUP_DIR="$STATE_WD/backups/$(date -u +%Y%m%dT%H%M%SZ)"

SRC_1892_STATE="$LOCAL_REPO/.local/tasks/1892/state"
SRC_2278_RECEIPT="$LOCAL_REPO/.local/tasks/2278-understat-recovery/api-receipt.json"
SRC_SS_WD="$LOCAL_REPO/.local/runtime/sofascore-pipeline-watchdog"

echo "=== stage2_cutover.sh mode=$mode ==="

for req in "$WATCHDOG_SRC/pin_cpus.sh" "$WATCHDOG_SRC/night_runner.sh" "$WATCHDOG_SRC/status_page.py"; do
  [ -f "$req" ] || { echo "MISSING source: $req" >&2; exit 1; }
  echo "OK src: $req"
done

echo "--- State files to migrate into /var/lib/dpf ---"
for p in "$SRC_1892_STATE" "$SRC_2278_RECEIPT" "$SRC_SS_WD/pauses.json" "$SRC_SS_WD/state.json"; do
  if [ -e "$p" ]; then echo "PRESENT: $p"; else echo "ABSENT (skip): $p"; fi
done

echo "--- Crontab lines referencing .local/ ---"
crontab -l 2>/dev/null | grep '\.local/' || echo "NONE"

echo "--- Proposed CPU weight changes (read-only) ---"
bash "$WATCHDOG_SRC/pin_cpus.sh" --check

if [ "$mode" = "--check" ]; then
  echo "DRY-RUN complete. No host files, crontab, or containers were changed."
  exit 0
fi

# --apply path (explicit owner approval required)
mkdir -p "$STATE_WD/night-runner" "$STATE_SS" "$BACKUP_DIR"

if [ -d "$SRC_1892_STATE" ]; then
  cp -a "$SRC_1892_STATE/." "$STATE_WD/night-runner/"
fi
if [ -f "$SRC_2278_RECEIPT" ]; then
  cp -p "$SRC_2278_RECEIPT" "$STATE_WD/understat-2278-api-receipt.json"
fi
for f in pauses.json state.json; do
  if [ -f "$SRC_SS_WD/$f" ]; then
    cp -p "$SRC_SS_WD/$f" "$STATE_SS/$f"
  fi
done

for f in pin_cpus.sh night_runner.sh status_page.py; do
  if [ -f "$WATCHDOG_DST/$f" ]; then
    cp -p "$WATCHDOG_DST/$f" "$BACKUP_DIR/$f.before"
  fi
  cp "$WATCHDOG_SRC/$f" "$WATCHDOG_DST/.$f.tmp"
  chmod 0755 "$WATCHDOG_DST/.$f.tmp"
  mv -f "$WATCHDOG_DST/.$f.tmp" "$WATCHDOG_DST/$f"
done

crontab -l > "$BACKUP_DIR/crontab.before"
python3 - "$BACKUP_DIR/crontab.before" "$BACKUP_DIR/crontab.after" "$WATCHDOG_DST" "$STATE_SS" <<'PY'
import sys
src, dst, wd_dst, ss_dir = sys.argv[1:5]
with open(src, encoding="utf-8") as f:
    text = f.read()
text = text.replace(
    "/root/data-platform-football/.local/tasks/1892/night_runner.sh",
    f"{wd_dst}/night_runner.sh",
)
text = text.replace(
    "/root/data-platform-football/.local/runtime/sofascore-pipeline-watchdog",
    ss_dir,
)
with open(dst, "w", encoding="utf-8") as f:
    f.write(text)
PY
crontab "$BACKUP_DIR/crontab.after"

bash "$WATCHDOG_DST/pin_cpus.sh" --weights
echo "APPLY complete. Backups saved in $BACKUP_DIR"
