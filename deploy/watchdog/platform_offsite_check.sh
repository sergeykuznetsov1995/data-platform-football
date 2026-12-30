#!/usr/bin/env bash
# Daily check (owner decision 27.12.2026): alert if today's offsite copy did not succeed.
# Runs after platform_backup.sh (starts 20:10 UTC, timeout 90 min).
set -uo pipefail

LAST_JSON="${PLATFORM_BACKUP_LAST_JSON:-/root/backups/platform/last.json}"
TG_SEND="${TG_SEND:-/root/.claude/hooks/tg-send.sh}"
today="$(date -u +%F)"

verdict="$(python3 - "$LAST_JSON" "$today" <<'PY'
import json, sys
path, today = sys.argv[1], sys.argv[2]
try:
    d = json.load(open(path))
except Exception as exc:
    print(f"BAD last.json unreadable: {exc.__class__.__name__}")
    sys.exit(0)
status = (d.get("offsite_sync") or {}).get("status")
if d.get("date") != today:
    print(f"BAD no backup for {today} (last {d.get('date')})")
elif d.get("rc") != 0:
    print(f"BAD local backup rc={d.get('rc')}")
elif status != "ok":
    print(f"BAD offsite status={status}")
else:
    print("OK")
PY
)"

echo "[$(date -u '+%F %T')] offsite check: $verdict"
if [ "$verdict" != "OK" ]; then
    "$TG_SEND" "Сейф копий: сегодняшняя копия вне сервера не сделана (${verdict#BAD }). Журнал: /root/watchdog/platform_backup.log" || true
fi
