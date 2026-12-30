#!/usr/bin/env bash
# Weekly retention for the offsite restic repository (owner decision 27.12.2026):
# keep 7 daily + 4 weekly snapshots, then prune unreferenced data.
# Reads repository settings from the same config as platform_offsite_sync.sh;
# never prints credentials. Usage: platform_offsite_prune.sh [--dry-run]
set -uo pipefail
umask 077

CONF="${PLATFORM_OFFSITE_CONF:-/etc/dpf-backup/offsite.conf}"
TG_SEND="${TG_SEND:-/root/.claude/hooks/tg-send.sh}"
MODE="${1:-apply}"
ts() { date -u '+%F %T'; }

if [ ! -f "$CONF" ]; then
    echo "[$(ts)] offsite config absent; nothing to prune"
    exit 0
fi
# shellcheck source=/dev/null
source "$CONF"

if [ "${OFFSITE_BACKEND:-}" != "restic" ] || [ -z "${OFFSITE_TARGET:-}" ]; then
    echo "[$(ts)] backend is not restic or target empty; nothing to prune"
    exit 0
fi

echo "[$(ts)] offsite prune start mode=$MODE"
if [ "$MODE" = "--dry-run" ]; then
    restic -r "$OFFSITE_TARGET" forget --keep-daily 7 --keep-weekly 4 --dry-run --compact
else
    restic -r "$OFFSITE_TARGET" forget --keep-daily 7 --keep-weekly 4 --prune --compact
fi
rc=$?
echo "[$(ts)] offsite prune end rc=$rc"

if [ "$rc" != 0 ] && [ "$MODE" != "--dry-run" ]; then
    "$TG_SEND" "Сейф копий: еженедельная чистка старых копий не прошла (код $rc). Журнал: /root/watchdog/platform_offsite_prune_cron.log" || true
fi
exit "$rc"
