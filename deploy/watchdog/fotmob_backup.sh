#!/usr/bin/env bash
# Минимальный бэкап контура FotMob (#1286, hardened):
#   1) метабаза изолята FotMob (fotmob-airflow-metadb, с таймаутами);
#   2) состояния хоста (/root/fotmob_history_backfill/state и /root/watchdog/state);
#   3) Lakekeeper БД + bounded metadata/ Bronze FotMob — пропускаются по умолчанию,
#      если есть свежий (<30 ч) успешный platform_backup (02:45 UTC), чтобы не
#      дублировать дамп Lakekeeper и обход S3 в 03:33 UTC (флаг --include-shared-lakekeeper
#      включает принудительный локальный дамп; ключ шифрования ВСЕГДА кладётся
#      отдельно в FOTMOB_BACKUP_KEY_DIR, никогда внутрь lakekeeper-*.tar.gz).
set -uo pipefail
umask 077

DEST="${FOTMOB_BACKUP_DEST:-/root/backups/fotmob}"
KEY_DIR="${FOTMOB_BACKUP_KEY_DIR:-/root/backups/platform-keys}"
PLATFORM_LAST_JSON="${PLATFORM_BACKUP_LAST_JSON:-/root/backups/platform/last.json}"
LOG="${FOTMOB_BACKUP_LOG:-/root/watchdog/fotmob_backup.log}"
CONTAINER="${FOTMOB_BACKUP_CONTAINER:-fotmob-airflow-metadb}"
METADATA_CONTAINER="${FOTMOB_BACKUP_METADATA_CONTAINER:-fotmob-airflow-scheduler}"
MAX_SNAPSHOTS="${FOTMOB_BACKUP_MAX_SNAPSHOTS:-3}"
PG_TIMEOUT="${FOTMOB_BACKUP_PG_TIMEOUT:-600}"
META_TIMEOUT="${FOTMOB_BACKUP_META_TIMEOUT:-1200}"
DB_USER=airflow
DB_NAME=airflow
KEEP_DAYS=14
MIN_DUMP_BYTES=$((1024 * 1024))
STATE_DIRS=(root/fotmob_history_backfill/state root/watchdog/state)

DRY_RUN=0
INCLUDE_SHARED_LAKEKEEPER=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=1 ;;
        --include-shared-lakekeeper) INCLUDE_SHARED_LAKEKEEPER=1 ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
    shift
done

DATE="$(date -u +%F)"
DUMP_NAME="metadb-${DATE}.dump"
TAR_NAME="state-${DATE}.tar.gz"

metadb_ok=false; metadb_bytes=0; metadb_reason=""
state_ok=false;  state_bytes=0;  state_reason=""
counts_before=""; counts_after=""
lakekeeper_ok=false; lakekeeper_bytes=0; lakekeeper_reason="не выполнено"
metadata_ok=false; metadata_bytes=0; metadata_reason="не выполнено"
LAKE_NAME="lakekeeper-${DATE}.dump"
META_NAME="metadata-${DATE}.tar.gz"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HELPER="${FOTMOB_BACKUP_META_HELPER:-$SCRIPT_DIR/backup_metadata.py}"
rc=1

log() {
    local msg="[$(date -u +'%F %T')] $*"
    if [ "$DRY_RUN" = 1 ]; then echo "$msg"; else echo "$msg" | tee -a "$LOG"; fi
}

say() { [ "$DRY_RUN" = 1 ] && echo "  \$ $*"; }

json_esc() { printf '%s' "${1//\\/\\\\}" | sed 's/"/\\"/g; s/\t/ /g' | tr -d '\n'; }

fresh_platform_backup_covers_shared() {
    [ -f "$PLATFORM_LAST_JSON" ] || return 1
    python3 - "$PLATFORM_LAST_JSON" <<'PY' 2>/dev/null
from datetime import datetime, timezone
import json, sys

d = json.load(open(sys.argv[1]))
if d.get("rc") != 0:
    raise SystemExit(1)
sec = d.get("sections") or {}
for req in ("pg_main", "key_backup", "iceberg_metadata"):
    if not (sec.get(req) or {}).get("ok"):
        raise SystemExit(1)
raw_ts = str(d.get("finished_at") or "").strip()
if raw_ts.endswith("Z"):
    raw_ts = raw_ts[:-1] + "+00:00"
finished = datetime.fromisoformat(raw_ts).astimezone(timezone.utc)
age_h = (datetime.now(timezone.utc) - finished).total_seconds() / 3600.0
if age_h > 30.0:
    raise SystemExit(1)
PY
}

counts() {
    if [ "$DRY_RUN" = 1 ]; then
        say "timeout 30 docker exec $CONTAINER psql -U $DB_USER -d $DB_NAME -Atc \"SELECT counts…\"" >&2
        printf '{"dag_run":0,"task_instance":0,"variable":0}'
        return 0
    fi
    local out
    out="$(timeout 30 docker exec -e PGOPTIONS='-c statement_timeout=25s' "$CONTAINER" \
        psql -U "$DB_USER" -d "$DB_NAME" -Atc \
        "SELECT (SELECT count(*) FROM dag_run)||' '||(SELECT count(*) FROM task_instance)||' '||(SELECT count(*) FROM variable)" 2>/dev/null)"
    local a b c
    read -r a b c <<<"$out"
    if [ -n "${c:-}" ]; then
        printf '{"dag_run":%d,"task_instance":%d,"variable":%d}' "$a" "$b" "$c"
    else
        printf 'null'
    fi
}

write_last() {
    local finished; finished="$(date -u +'%FT%TZ')"
    local payload
    payload="$(printf '{\n "date": "%s",\n "finished_at": "%s",\n "rc": %d,\n "metadb": {"ok": %s, "bytes": %d, "file": "%s", "reason": "%s"},\n "state": {"ok": %s, "bytes": %d, "file": "%s", "reason": "%s"},\n "lakekeeper": {"ok": %s, "bytes": %d, "file": "%s", "reason": "%s"},\n "metadata": {"ok": %s, "bytes": %d, "file": "%s", "reason": "%s"},\n "counts_before": %s,\n "counts_after": %s\n}\n' \
        "$DATE" "$finished" "$rc" \
        "$metadb_ok" "$metadb_bytes" "$DUMP_NAME" "$(json_esc "$metadb_reason")" \
        "$state_ok" "$state_bytes" "$TAR_NAME" "$(json_esc "$state_reason")" \
        "$lakekeeper_ok" "$lakekeeper_bytes" "$LAKE_NAME" "$(json_esc "$lakekeeper_reason")" \
        "$metadata_ok" "$metadata_bytes" "$META_NAME" "$(json_esc "$metadata_reason")" \
        "${counts_before:-null}" "${counts_after:-null}")"
    if [ "$DRY_RUN" = 1 ]; then
        echo "  \$ cat > $DEST/last.json <<EOF"; echo "$payload"; echo "  EOF"
        return 0
    fi
    local tmp="$DEST/.last.json.$$"
    if printf '%s' "$payload" > "$tmp" 2>/dev/null && chmod 600 "$tmp" && mv -f "$tmp" "$DEST/last.json"; then
        log "last.json записан: rc=$rc metadb=$metadb_ok state=$state_ok"
    else
        rm -f "$tmp"
        log "‼️ last.json НЕ записан"
    fi
}

if [ "$DRY_RUN" = 1 ]; then
    say "mkdir -p $DEST $KEY_DIR && chmod 700 $DEST $KEY_DIR"
    run_stage="$DEST/.run.DRY_RUN"
else
    mkdir -p "$DEST" "$KEY_DIR" && chmod 700 "$DEST" "$KEY_DIR" || exit 1
    exec 9>"$DEST/.backup.lock" || exit 1
    flock -n 9 || { echo "бэкап уже выполняется" >&2; exit 1; }
    run_stage="$(mktemp -d "$DEST/.run.XXXXXX")" || exit 1
fi

finish() {
    write_last
    [ "$DRY_RUN" = 1 ] || rm -rf -- "$run_stage"
}
trap finish EXIT

log "=== бэкап FotMob $DATE start (dry-run=$DRY_RUN) ==="

# --- 1. метабаза (с таймаутами) ----------------------------------------------
counts_before="$(counts)"
log "счётчики до: $counts_before"

tmp_dump="$run_stage/${DUMP_NAME}.tmp"
if [ "$DRY_RUN" = 1 ]; then
    say "timeout $PG_TIMEOUT docker exec -e PGOPTIONS='-c statement_timeout=540s' $CONTAINER pg_dump -U $DB_USER -d $DB_NAME -Fc -Z6 > $tmp_dump"
    say "stat -c%s $tmp_dump   # ждём >= $MIN_DUMP_BYTES"
    say "timeout $PG_TIMEOUT docker exec -i $CONTAINER pg_restore -f /dev/null < $tmp_dump"
    say "mv $tmp_dump $DEST/$DUMP_NAME"
    metadb_ok=true; metadb_bytes=0
else
    timeout "$PG_TIMEOUT" docker exec -e PGOPTIONS='-c statement_timeout=540s' "$CONTAINER" \
        pg_dump -U "$DB_USER" -d "$DB_NAME" -Fc -Z6 > "$tmp_dump" 2>>"$LOG"
    dump_rc=$?
    if [ "$dump_rc" != 0 ]; then
        metadb_reason="pg_dump rc=$dump_rc"
    else
        metadb_bytes="$(stat -c%s "$tmp_dump" 2>/dev/null || echo 0)"
        if [ "$metadb_bytes" -lt "$MIN_DUMP_BYTES" ]; then
            metadb_reason="дамп $metadb_bytes B < $MIN_DUMP_BYTES B"
        else
            timeout "$PG_TIMEOUT" docker exec -i "$CONTAINER" pg_restore -f /dev/null < "$tmp_dump" 2>>"$LOG"
            vrc=$?
            if [ "$vrc" != 0 ]; then
                metadb_reason="pg_restore -f /dev/null rc=$vrc (дамп нечитаем)"
            elif chmod 600 "$tmp_dump" && mv -f "$tmp_dump" "$DEST/$DUMP_NAME"; then
                metadb_ok=true
            else
                metadb_reason="mv дампа не удался"
            fi
        fi
    fi
    [ "$metadb_ok" = true ] || rm -f "$tmp_dump"
fi
log "метабаза: ok=$metadb_ok bytes=$metadb_bytes ${metadb_reason:+reason=$metadb_reason}"

counts_after="$(counts)"
log "счётчики после: $counts_after"

# --- 2. состояния хоста ------------------------------------------------------
tmp_tar="$run_stage/${TAR_NAME}.tmp"
if [ "$DRY_RUN" = 1 ]; then
    say "tar -czf $tmp_tar -C / --exclude='root/fotmob_history_backfill/state/driver.log' --exclude='*.lock' --warning=no-file-changed ${STATE_DIRS[*]}"
    say "mv $tmp_tar $DEST/$TAR_NAME"
    state_ok=true; state_bytes=0
else
    tar -czf "$tmp_tar" -C / \
        --exclude='root/fotmob_history_backfill/state/driver.log' \
        --exclude='*.lock' \
        --warning=no-file-changed "${STATE_DIRS[@]}" 2>>"$LOG"
    tar_rc=$?
    if [ "$tar_rc" -gt 1 ]; then
        state_reason="tar rc=$tar_rc"
        rm -f "$tmp_tar"
    else
        state_bytes="$(stat -c%s "$tmp_tar" 2>/dev/null || echo 0)"
        if [ "$state_bytes" -lt 1024 ]; then
            state_reason="архив $state_bytes B — пусто"
            rm -f "$tmp_tar"
        elif chmod 600 "$tmp_tar" && mv -f "$tmp_tar" "$DEST/$TAR_NAME"; then
            state_ok=true
            [ "$tar_rc" = 1 ] && log "tar rc=1 (файл менялся при чтении) — предупреждение"
        else
            state_reason="mv архива не удался"
        fi
    fi
fi
log "состояния: ok=$state_ok bytes=$state_bytes ${state_reason:+reason=$state_reason}"

# --- 3. Lakekeeper + metadata (без смешивания ключа с дампом!) ---------------
if [ "$INCLUDE_SHARED_LAKEKEEPER" != 1 ] && fresh_platform_backup_covers_shared; then
    lakekeeper_ok=true; lakekeeper_bytes=0; lakekeeper_reason="covered_by_fresh_platform_backup"
    metadata_ok=true; metadata_bytes=0; metadata_reason="covered_by_fresh_platform_backup"
    log "Lakekeeper и metadata покрыты свежим platform_backup (<30h); дублирование пропущено"
elif [ "$DRY_RUN" = 1 ]; then
    say "Lakekeeper key -> $KEY_DIR/lakekeeper-encryption-key-<sha8>.txt (chmod 600; NOT inside $DEST/$LAKE_NAME)"
    say "timeout $PG_TIMEOUT docker exec postgres pg_dump -U lakekeeper -d lakekeeper -Fc -Z6 > $DEST/$LAKE_NAME"
    say "timeout $META_TIMEOUT docker exec -i $METADATA_CONTAINER python - stream --max-snapshots $MAX_SNAPSHOTS < $HELPER > $DEST/$META_NAME"
    lakekeeper_ok=true; metadata_ok=true
    lakekeeper_reason=""; metadata_reason=""
else
    tmp_key="$KEY_DIR/.fotmob-lakekeeper-key.$$"
    tmp_lake="$run_stage/$LAKE_NAME.tmp"
    tmp_meta="$run_stage/$META_NAME.tmp"
    if timeout 30 docker inspect --format '{{range .Config.Env}}{{if eq (index (split . "=") 0) "LAKEKEEPER__PG_ENCRYPTION_KEY"}}{{println (join (slice (split . "=") 1) "=")}}{{end}}{{end}}' lakekeeper > "$tmp_key" 2>/dev/null \
        && LC_ALL=C grep -q '[^[:space:]]' "$tmp_key" \
        && chmod 600 "$tmp_key"; then
        key_sha8="$(sha256sum "$tmp_key" | awk '{print substr($1,1,8)}')"
        mv -f "$tmp_key" "$KEY_DIR/lakekeeper-encryption-key-${key_sha8}.txt"
    else
        rm -f "$tmp_key"
        key_sha8=""
    fi

    if [ -n "${key_sha8:-}" ] \
        && timeout "$PG_TIMEOUT" docker exec -e PGOPTIONS='-c statement_timeout=540s' postgres \
            pg_dump -U lakekeeper -d lakekeeper -Fc -Z6 > "$tmp_lake" 2>/dev/null \
        && [ "$(stat -c%s "$tmp_lake" 2>/dev/null || echo 0)" -ge "$MIN_DUMP_BYTES" ] \
        && timeout "$PG_TIMEOUT" docker exec -i postgres pg_restore -f /dev/null < "$tmp_lake" 2>/dev/null \
        && chmod 600 "$tmp_lake" \
        && mv -f "$tmp_lake" "$DEST/$LAKE_NAME"; then
        lakekeeper_ok=true; lakekeeper_reason=""
        lakekeeper_bytes="$(stat -c%s "$DEST/$LAKE_NAME")"
    else
        lakekeeper_reason="дамп, ключ или проверка Lakekeeper не удались"
        rm -f "$tmp_lake"
    fi

    if timeout "$META_TIMEOUT" docker exec -i "$METADATA_CONTAINER" \
        python - stream --max-snapshots "$MAX_SNAPSHOTS" < "$HELPER" > "$tmp_meta" 2>/dev/null \
        && python3 "$HELPER" verify "$tmp_meta" 2>/dev/null \
        && chmod 600 "$tmp_meta" \
        && mv -f "$tmp_meta" "$DEST/$META_NAME"; then
        metadata_ok=true; metadata_reason=""
        metadata_bytes="$(stat -c%s "$DEST/$META_NAME")"
    else
        metadata_reason="каталог или копирование metadata не прошли проверку"
        rm -f "$tmp_meta"
    fi
fi
log "Lakekeeper: ok=$lakekeeper_ok (${lakekeeper_reason:-direct}); metadata: ok=$metadata_ok (${metadata_reason:-direct})"

# --- 4. ротация: только после успешного прогона ------------------------------
if [ "$metadb_ok" = true ] && [ "$state_ok" = true ] && [ "$lakekeeper_ok" = true ] && [ "$metadata_ok" = true ]; then
    rc=0
    if [ "$DRY_RUN" = 1 ]; then
        say "find $DEST -maxdepth 1 -type f \\( -name 'metadb-*.dump' -o -name 'state-*.tar.gz' -o -name 'lakekeeper-*' -o -name 'metadata-*.tar.gz' -o -name '*.tmp' \\) -mtime +$KEEP_DAYS -print -delete"
    elif [ "$DEST" = "/root/backups/fotmob" ] || [ -n "${FOTMOB_BACKUP_DEST:-}" ]; then
        deleted="$(find "$DEST" -maxdepth 1 -type f \
            \( -name 'metadb-*.dump' -o -name 'state-*.tar.gz' -o -name 'lakekeeper-*' -o -name 'metadata-*.tar.gz' -o -name '*.tmp' \) \
            -mtime +"$KEEP_DAYS" -print -delete 2>/dev/null | wc -l)"
        log "ротация: удалено старше $KEEP_DAYS сут — $deleted"
    fi
else
    log "ротация пропущена: прогон неуспешен"
fi

log "=== бэкап FotMob $DATE end rc=$rc ==="
exit "$rc"
