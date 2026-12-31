#!/usr/bin/env bash
# Минимальный бэкап контура FotMob (#1286, волна 1 дорожной карты).
#
# Что копируется:
#   1) метабаза изолята FotMob — БД airflow контейнера fotmob-airflow-metadb
#      (pg_dump -Fc -Z6 ПОТОКОМ в stdout на хост; внутрь контейнера не пишем);
#   2) состояния хоста — /root/fotmob_history_backfill/state (кампания истории)
#      и /root/watchdog/state (сторожа, защёлки автомата доставки).
# Также копируются БД Lakekeeper с ключом и metadata/ Bronze FotMob.
# НЕ копируется том S3 (data-файлы). Копия лежит на том же диске /dev/vda3 — это защита от логической
# потери (снесли БД, затёрли state), не от смерти диска.
#
# Скрипт ТОЛЬКО читает контур: pg_dump и tar не меняют ни метабазу, ни файлы кампании.
# Маркеры state/STOP, state/campaign_enabled и суточные защёлки — рабочие органы
# автомата доставки: копируются как есть, не трогаются и не толкуются как авария.
#
# Итог прогона — DEST/last.json (пишется ВСЕГДА, из trap EXIT): его читает утренняя
# сводка (функция fotmob_backup_status в morning_report.py).
#
# Запуск: bash fotmob_backup.sh [--dry-run]
#   --dry-run — печатает команды, ничего не пишет (ни DEST, ни лог, ни last.json).
# Cron (устанавливает владелец): 33 3 * * * — см. crontab.line пакета.
set -uo pipefail
umask 077   # дамп метабазы и last.json — 0600: там служебные данные Airflow,
            # а при появлении connections в изоляте — и fernet-секреты

DEST="${FOTMOB_BACKUP_DEST:-/root/backups/fotmob}"
LOG="${FOTMOB_BACKUP_LOG:-/root/watchdog/fotmob_backup.log}"
CONTAINER="${FOTMOB_BACKUP_CONTAINER:-fotmob-airflow-metadb}"
METADATA_CONTAINER="${FOTMOB_BACKUP_METADATA_CONTAINER:-fotmob-airflow-scheduler}"
DB_USER=airflow
DB_NAME=airflow
KEEP_DAYS=14                      # 14 × ~19 МиБ ≈ 270 МБ
MIN_DUMP_BYTES=$((1024 * 1024))   # дамп 80-МБ базы меньше 1 МиБ = обрыв, а не бэкап
CAMPAIGN_STATE_REL="root/fotmob_history_backfill/state"
if [ -d "/var/lib/dpf/fotmob/history-backfill/state" ]; then
    CAMPAIGN_STATE_REL="var/lib/dpf/fotmob/history-backfill/state"
fi
STATE_DIRS=("$CAMPAIGN_STATE_REL" root/watchdog/state)

DRY_RUN=0
[ "${1:-}" = "--dry-run" ] && DRY_RUN=1

DATE="$(date -u +%F)"
DUMP_NAME="metadb-${DATE}.dump"
TAR_NAME="state-${DATE}.tar.gz"

metadb_ok=false; metadb_bytes=0; metadb_reason=""
state_ok=false;  state_bytes=0;  state_reason=""
counts_before=""; counts_after=""
lakekeeper_ok=false; lakekeeper_bytes=0; lakekeeper_reason="не выполнено"
metadata_ok=false; metadata_bytes=0; metadata_reason="не выполнено"
LAKE_NAME="lakekeeper-${DATE}.tar.gz"
META_NAME="metadata-${DATE}.tar.gz"
HELPER="$(dirname "${BASH_SOURCE[0]}")/backup_metadata.py"
rc=1

log() {
    local msg="[$(date -u +'%F %T')] $*"
    if [ "$DRY_RUN" = 1 ]; then echo "$msg"; else echo "$msg" | tee -a "$LOG"; fi
}

say() { [ "$DRY_RUN" = 1 ] && echo "  \$ $*"; }

json_esc() { printf '%s' "${1//\\/\\\\}" | sed 's/"/\\"/g; s/\t/ /g' | tr -d '\n'; }

# Счётчики строк метабазы до и после дампа. Метабаза пишется непрерывно, точного
# равенства «до == после» не бывает — репетиция восстановления сверяет счётчики
# восстановленной БД с КОРИДОРОМ [до; после].
counts() {
    if [ "$DRY_RUN" = 1 ]; then
        # печать команды — в stderr: stdout этой функции забирает $( ) под JSON
        say "docker exec $CONTAINER psql -U $DB_USER -d $DB_NAME -Atc \"SELECT counts…\"" >&2
        printf '{"dag_run":0,"task_instance":0,"variable":0}'
        return 0
    fi
    local out
    out="$(docker exec "$CONTAINER" psql -U "$DB_USER" -d "$DB_NAME" -Atc \
        "SELECT (SELECT count(*) FROM dag_run)||' '||(SELECT count(*) FROM task_instance)||' '||(SELECT count(*) FROM variable)" 2>/dev/null)"
    local a b c
    read -r a b c <<<"$out"
    if [ -n "${c:-}" ]; then
        printf '{"dag_run":%d,"task_instance":%d,"variable":%d}' "$a" "$b" "$c"
    else
        printf 'null'
    fi
}

# last.json пишется ВСЕГДА, чем бы ни кончились шаги: иначе упавший pg_dump оставил бы
# сводке вчерашний ok:true и она краснела бы только по возрасту, через сутки.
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
    if printf '%s' "$payload" > "$tmp" 2>/dev/null && mv -f "$tmp" "$DEST/last.json"; then
        log "last.json записан: rc=$rc metadb=$metadb_ok state=$state_ok"
    else
        rm -f "$tmp"
        log "‼️ last.json НЕ записан"
    fi
}
if [ "$DRY_RUN" = 1 ]; then
    say "mkdir -p $DEST && chmod 700 $DEST"
    run_stage="$DEST/.run.DRY_RUN"
else
    mkdir -p "$DEST" && chmod 700 "$DEST" || exit 1
    # Отклонённый конкурент не должен перезаписывать last.json активного запуска.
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

# --- 1. метабаза -------------------------------------------------------------
counts_before="$(counts)"
log "счётчики до: $counts_before"

tmp_dump="$run_stage/${DUMP_NAME}.tmp"
if [ "$DRY_RUN" = 1 ]; then
    say "docker exec $CONTAINER pg_dump -U $DB_USER -d $DB_NAME -Fc -Z6 > $tmp_dump"
    say "stat -c%s $tmp_dump   # ждём >= $MIN_DUMP_BYTES"
    say "docker exec -i $CONTAINER pg_restore -f /dev/null < $tmp_dump   # полное чтение дампа"
    say "mv $tmp_dump $DEST/$DUMP_NAME"
    metadb_ok=true; metadb_bytes=0
else
    docker exec "$CONTAINER" pg_dump -U "$DB_USER" -d "$DB_NAME" -Fc -Z6 > "$tmp_dump" 2>>"$LOG"
    dump_rc=$?
    if [ "$dump_rc" != 0 ]; then
        metadb_reason="pg_dump rc=$dump_rc"
    else
        metadb_bytes="$(stat -c%s "$tmp_dump" 2>/dev/null || echo 0)"
        if [ "$metadb_bytes" -lt "$MIN_DUMP_BYTES" ]; then
            metadb_reason="дамп $metadb_bytes B < $MIN_DUMP_BYTES B"
        else
            # Полное чтение и распаковка ВСЕХ блоков (-l читал бы только оглавление и
            # пропустил бы обрыв потока в середине); БД при этом не трогается.
            docker exec -i "$CONTAINER" pg_restore -f /dev/null < "$tmp_dump" 2>>"$LOG"
            vrc=$?
            if [ "$vrc" != 0 ]; then
                metadb_reason="pg_restore -f /dev/null rc=$vrc (дамп нечитаем)"
            elif mv -f "$tmp_dump" "$DEST/$DUMP_NAME"; then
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
# Исключается ИМЕННО driver.log (802 КБ из 876 КБ каталога), а не '*.log':
# state/attempts.log — живой счётчик попыток кампании, без него копия бессмысленна.
tmp_tar="$run_stage/${TAR_NAME}.tmp"
if [ "$DRY_RUN" = 1 ]; then
    say "tar -czf $tmp_tar -C / --exclude='${CAMPAIGN_STATE_REL}/driver.log' --exclude='*.lock' --warning=no-file-changed ${STATE_DIRS[*]}"
    say "mv $tmp_tar $DEST/$TAR_NAME"
    state_ok=true; state_bytes=0
else
    tar -czf "$tmp_tar" -C / \
        --exclude="${CAMPAIGN_STATE_REL}/driver.log" \
        --exclude='*.lock' \
        --warning=no-file-changed "${STATE_DIRS[@]}" 2>>"$LOG"
    tar_rc=$?
    # rc=1 у tar — «файл изменился во время чтения» (кампания пишет heartbeat/attempts
    # непрерывно, записи не атомарны): это предупреждение, архив валиден.
    if [ "$tar_rc" -gt 1 ]; then
        state_reason="tar rc=$tar_rc"
        rm -f "$tmp_tar"
    else
        state_bytes="$(stat -c%s "$tmp_tar" 2>/dev/null || echo 0)"
        if [ "$state_bytes" -lt 1024 ]; then
            state_reason="архив $state_bytes B — пусто"
            rm -f "$tmp_tar"
        elif mv -f "$tmp_tar" "$DEST/$TAR_NAME"; then
            state_ok=true
            [ "$tar_rc" = 1 ] && log "tar rc=1 (файл менялся при чтении) — предупреждение"
        else
            state_reason="mv архива не удался"
        fi
    fi
fi
log "состояния: ok=$state_ok bytes=$state_bytes ${state_reason:+reason=$state_reason}"

# --- 3. Lakekeeper: атомарный комплект дамп + соответствующий ключ ---------
if [ "$DRY_RUN" = 1 ]; then
    say "Lakekeeper: pg_dump -Fc -Z6; pg_restore -f /dev/null; archive with private encryption key"
    say "docker exec -i $METADATA_CONTAINER python - stream < $HELPER > <temporary metadata archive>"
    say "python3 $HELPER verify <temporary metadata archive>"
    lakekeeper_ok=true; metadata_ok=true
    lakekeeper_reason=""; metadata_reason=""
else
    stage="$(mktemp -d "$run_stage/.lakekeeper.XXXXXX")" || exit 1
    tmp_lake="$run_stage/$LAKE_NAME.tmp"
    tmp_meta="$run_stage/$META_NAME.tmp"
    # Не печатать env целиком, значение ключа или stderr сервисов.
    if docker inspect --format '{{range .Config.Env}}{{if eq (index (split . "=") 0) "LAKEKEEPER__PG_ENCRYPTION_KEY"}}{{println (join (slice (split . "=") 1) "=")}}{{end}}{{end}}' lakekeeper > "$stage/encryption.key" 2>/dev/null \
        && LC_ALL=C grep -q '[^[:space:]]' "$stage/encryption.key" \
        && chmod 600 "$stage/encryption.key" \
        && docker exec postgres pg_dump -U lakekeeper -d lakekeeper -Fc -Z6 > "$stage/lakekeeper.dump" 2>/dev/null \
        && [ "$(stat -c%s "$stage/lakekeeper.dump")" -ge "$MIN_DUMP_BYTES" ] \
        && docker exec -i postgres pg_restore -f /dev/null < "$stage/lakekeeper.dump" 2>/dev/null \
        && tar -czf "$tmp_lake" -C "$stage" lakekeeper.dump encryption.key \
        && tar -tzf "$tmp_lake" >/dev/null \
        && mv -f "$tmp_lake" "$DEST/$LAKE_NAME"; then
        lakekeeper_ok=true; lakekeeper_reason=""
        lakekeeper_bytes="$(stat -c%s "$DEST/$LAKE_NAME")"
    else
        lakekeeper_reason="дамп, ключ или проверка Lakekeeper не удались"
    fi
    rm -rf -- "$stage"
    rm -f "$tmp_lake"
    if docker exec -i "$METADATA_CONTAINER" python - stream < "$HELPER" > "$tmp_meta" 2>/dev/null \
        && python3 "$HELPER" verify "$tmp_meta" 2>/dev/null \
        && mv -f "$tmp_meta" "$DEST/$META_NAME"; then
        metadata_ok=true; metadata_reason=""
        metadata_bytes="$(stat -c%s "$DEST/$META_NAME")"
    else
        metadata_reason="каталог или копирование metadata не прошли проверку"
        rm -f "$tmp_meta"
    fi
fi
log "Lakekeeper: ok=$lakekeeper_ok; metadata: ok=$metadata_ok"

# --- 3. ротация: только после успешного прогона ------------------------------
# Неудачный прогон старые копии не удаляет — иначе серия отказов вымела бы всё.
if [ "$metadb_ok" = true ] && [ "$state_ok" = true ] && [ "$lakekeeper_ok" = true ] && [ "$metadata_ok" = true ]; then
    rc=0
    if [ "$DRY_RUN" = 1 ]; then
        say "find $DEST -maxdepth 1 -type f \\( -name 'metadb-*.dump' -o -name 'state-*.tar.gz' -o -name 'lakekeeper-*.tar.gz' -o -name 'metadata-*.tar.gz' -o -name '*.tmp' \\) -mtime +$KEEP_DAYS -print -delete"
    # Защита от ротации не в своём каталоге: либо штатный DEST, либо каталог, явно
    # заданный через FOTMOB_BACKUP_DEST (так гоняются тесты ротации — во временном).
    elif [ "$DEST" = "/root/backups/fotmob" ] || [ -n "${FOTMOB_BACKUP_DEST:-}" ]; then
        deleted="$(find "$DEST" -maxdepth 1 -type f \
            \( -name 'metadb-*.dump' -o -name 'state-*.tar.gz' -o -name 'lakekeeper-*.tar.gz' -o -name 'metadata-*.tar.gz' -o -name '*.tmp' \) \
            -mtime +"$KEEP_DAYS" -print -delete 2>/dev/null | wc -l)"
        log "ротация: удалено старше $KEEP_DAYS сут — $deleted"
    fi
else
    log "ротация пропущена: прогон неуспешен"
fi

log "=== бэкап FotMob $DATE end rc=$rc ==="
exit "$rc"
