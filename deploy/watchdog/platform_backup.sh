#!/usr/bin/env bash
# Full platform backup (all active Postgres DBs, content-addressed Lakekeeper key
# in separate vault dir, per-date backup_meta.json, SeaweedFS filer index,
# bounded-parallel Iceberg namespaces metadata, expanded non-secret host configs,
# optional age/gpg encrypted secrets vault bundle, and offsite sync hook).
#
# Read-only with respect to production services: never restarts containers,
# never modifies /root/dpf-whoscored-merge or /root/backups/fotmob, and never
# prints credentials/keys into logs or last.json.
set -uo pipefail
umask 077

DEST="${PLATFORM_BACKUP_DEST:-/root/backups/platform}"
KEY_DIR="${PLATFORM_BACKUP_KEY_DIR:-/root/backups/platform-keys}"
LOG="${PLATFORM_BACKUP_LOG:-/root/watchdog/platform_backup.log}"
KEEP_DAYS="${PLATFORM_BACKUP_KEEP_DAYS:-7}"
SEAWEEDFS_FILER_DIR="${PLATFORM_BACKUP_FILER_DIR:-/var/lib/docker/volumes/seaweedfs_data/_data/filerldb2}"
MAIN_PG_CONTAINER="${PLATFORM_BACKUP_PG_CONTAINER:-postgres}"
METADATA_CONTAINER="${PLATFORM_BACKUP_METADATA_CONTAINER:-airflow-scheduler}"
METADATA_WORKERS="${PLATFORM_BACKUP_METADATA_WORKERS:-4}"
PG_DUMP_TIMEOUT="${PLATFORM_BACKUP_PG_TIMEOUT:-900}"
METADATA_TIMEOUT="${PLATFORM_BACKUP_METADATA_TIMEOUT:-1800}"
OFFSITE_TIMEOUT="${PLATFORM_BACKUP_OFFSITE_TIMEOUT:-3600}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
META_HELPER="${PLATFORM_BACKUP_META_HELPER:-$SCRIPT_DIR/platform_backup_metadata.py}"
OFFSITE_HELPER="${PLATFORM_BACKUP_OFFSITE_HELPER:-$SCRIPT_DIR/platform_offsite_sync.sh}"

# Legacy empty hive_metastore DB retired from default backup set; override via PLATFORM_BACKUP_MAIN_DBS if needed.
if [ -n "${PLATFORM_BACKUP_MAIN_DBS:-}" ]; then
    read -r -a MAIN_DBS <<<"$PLATFORM_BACKUP_MAIN_DBS"
else
    MAIN_DBS=(lakekeeper airflow superset keycloak openmetadata)
fi

ISOLATED_PG_CONTAINERS=(
    fotmob-airflow-metadb
    sofascore-airflow-metadb
    transfermarkt-airflow-metadb
    whoscored-airflow-metadb
    espn-live-airflow-metadb-1
)

DRY_RUN=0
SKIP_FILER=0
SKIP_METADATA=0
SKIP_CONFIGS=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=1 ;;
        --skip-filer) SKIP_FILER=1 ;;
        --skip-metadata) SKIP_METADATA=1 ;;
        --skip-configs) SKIP_CONFIGS=1 ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
    shift
done

DATE="$(date -u +%F)"
rc=1

pg_main_ok=false;     pg_main_bytes=0;     pg_main_dur=0;     pg_main_reason="not_run"
key_ok=false;         key_sha8="";         key_dur=0;         key_reason="not_run"
pg_isolated_ok=false; pg_isolated_bytes=0; pg_isolated_dur=0; pg_isolated_reason="not_run"
filer_ok=false;       filer_bytes=0;       filer_dur=0;       filer_reason="not_run"
metadata_ok=false;    metadata_bytes=0;    metadata_dur=0;    metadata_reason="not_run"
configs_ok=false;     configs_bytes=0;     configs_dur=0;     configs_reason="not_run"
secrets_enc_status="not_configured"
offsite_status="not_run"; offsite_rc=0;    offsite_dur=0;     offsite_reason=""

log() {
    local msg="[$(date -u +'%F %T')] $*"
    if [ "$DRY_RUN" = 1 ]; then
        echo "$msg"
    else
        echo "$msg" | tee -a "$LOG"
    fi
}

say() { [ "$DRY_RUN" = 1 ] && echo "  \$ $*"; }

json_esc() { printf '%s' "${1//\\/\\\\}" | sed 's/"/\\"/g; s/\t/ /g' | tr -d '\n'; }

write_last() {
    local finished; finished="$(date -u +'%FT%TZ')"
    local payload
    payload="$(printf '{\n  "date": "%s",\n  "finished_at": "%s",\n  "rc": %d,\n  "sections": {\n    "pg_main": {"ok": %s, "bytes": %d, "duration_sec": %d, "reason": "%s"},\n    "key_backup": {"ok": %s, "sha256_prefix": "%s", "encrypted_secrets": "%s", "duration_sec": %d, "reason": "%s"},\n    "pg_isolated": {"ok": %s, "bytes": %d, "duration_sec": %d, "reason": "%s"},\n    "seaweedfs_filer": {"ok": %s, "bytes": %d, "duration_sec": %d, "reason": "%s"},\n    "iceberg_metadata": {"ok": %s, "bytes": %d, "duration_sec": %d, "reason": "%s"},\n    "configs": {"ok": %s, "bytes": %d, "duration_sec": %d, "reason": "%s"}\n  },\n  "offsite_sync": {"status": "%s", "rc": %d, "duration_sec": %d, "reason": "%s"}\n}\n' \
        "$DATE" "$finished" "$rc" \
        "$pg_main_ok" "$pg_main_bytes" "$pg_main_dur" "$(json_esc "$pg_main_reason")" \
        "$key_ok" "$(json_esc "$key_sha8")" "$(json_esc "$secrets_enc_status")" "$key_dur" "$(json_esc "$key_reason")" \
        "$pg_isolated_ok" "$pg_isolated_bytes" "$pg_isolated_dur" "$(json_esc "$pg_isolated_reason")" \
        "$filer_ok" "$filer_bytes" "$filer_dur" "$(json_esc "$filer_reason")" \
        "$metadata_ok" "$metadata_bytes" "$metadata_dur" "$(json_esc "$metadata_reason")" \
        "$configs_ok" "$configs_bytes" "$configs_dur" "$(json_esc "$configs_reason")" \
        "$(json_esc "$offsite_status")" "$offsite_rc" "$offsite_dur" "$(json_esc "$offsite_reason")")"

    if [ "$DRY_RUN" = 1 ]; then
        echo "  \$ cat > $DEST/last.json <<EOF"
        echo "$payload"
        echo "  EOF"
        return 0
    fi
    local tmp="$DEST/.last.json.$$"
    if printf '%s' "$payload" > "$tmp" 2>/dev/null && chmod 600 "$tmp" && mv -f "$tmp" "$DEST/last.json"; then
        log "last.json updated: rc=$rc offsite=$offsite_status"
    else
        rm -f "$tmp"
        log "ERROR: failed to write $DEST/last.json"
    fi
}

if [ "$DRY_RUN" = 1 ]; then
    say "mkdir -p $DEST $KEY_DIR && chmod 700 $DEST $KEY_DIR"
    run_stage="$DEST/.run.DRY_RUN"
else
    mkdir -p "$DEST" "$KEY_DIR" && chmod 700 "$DEST" "$KEY_DIR" || exit 1
    exec 9>"$DEST/.backup.lock" || exit 1
    flock -n 9 || { echo "platform backup already running" >&2; exit 1; }
    run_stage="$(mktemp -d "$DEST/.run.XXXXXX")" || exit 1
    day_stage="$run_stage/$DATE"
    mkdir -p "$day_stage" && chmod 700 "$day_stage" || exit 1
fi

finish() {
    write_last
    [ "$DRY_RUN" = 1 ] || rm -rf -- "$run_stage"
}
trap finish EXIT

log "=== platform backup $DATE start (dry-run=$DRY_RUN) ==="

# --- 1. Main Postgres (active DBs, bounded timeout) --------------------------
t0="$(date +%s)"
if [ "$DRY_RUN" = 1 ]; then
    for db in "${MAIN_DBS[@]}"; do
        say "timeout $PG_DUMP_TIMEOUT docker exec -e PGOPTIONS='-c statement_timeout=600s' $MAIN_PG_CONTAINER pg_dump -U postgres -d $db -Fc -Z6 > $run_stage/$DATE/pg_main_${db}.dump"
        say "timeout $PG_DUMP_TIMEOUT docker exec -i $MAIN_PG_CONTAINER pg_restore -f /dev/null < $run_stage/$DATE/pg_main_${db}.dump"
    done
    pg_main_ok=true; pg_main_reason=""
else
    pg_main_failed=""
    pg_main_total=0
    for db in "${MAIN_DBS[@]}"; do
        out_dump="$day_stage/pg_main_${db}.dump"
        min_bytes=1024
        [ "$db" = "lakekeeper" ] && min_bytes=1048576
        if ! timeout "$PG_DUMP_TIMEOUT" docker exec -e PGOPTIONS='-c statement_timeout=600s' "$MAIN_PG_CONTAINER" \
            pg_dump -U postgres -d "$db" -Fc -Z6 > "$out_dump" 2>>"$LOG"; then
            pg_main_failed="$db(pg_dump)"
            break
        fi
        sz="$(stat -c%s "$out_dump" 2>/dev/null || echo 0)"
        if [ "$sz" -lt "$min_bytes" ]; then
            pg_main_failed="$db(size=$sz<$min_bytes)"
            break
        fi
        if ! timeout "$PG_DUMP_TIMEOUT" docker exec -i "$MAIN_PG_CONTAINER" \
            pg_restore -f /dev/null < "$out_dump" 2>>"$LOG"; then
            pg_main_failed="$db(pg_restore_verify)"
            break
        fi
        chmod 600 "$out_dump"
        pg_main_total=$((pg_main_total + sz))
        log "pg_main[$db]: ok bytes=$sz"
    done
    pg_main_bytes="$pg_main_total"
    if [ -z "$pg_main_failed" ]; then
        pg_main_ok=true; pg_main_reason=""
    else
        pg_main_reason="failed on $pg_main_failed"
    fi
fi
pg_main_dur=$(( $(date +%s) - t0 ))
log "pg_main: ok=$pg_main_ok bytes=$pg_main_bytes dur=${pg_main_dur}s ${pg_main_reason:+reason=$pg_main_reason}"

# --- 2. Lakekeeper encryption key (content-addressed archive + separate vault)
t0="$(date +%s)"
if [ "$DRY_RUN" = 1 ]; then
    say "docker inspect LAKEKEEPER__PG_ENCRYPTION_KEY -> $KEY_DIR/lakekeeper-encryption-key-<sha8>.txt + $KEY_DIR/lakekeeper-encryption-key.txt (chmod 600; never logged)"
    key_ok=true; key_reason=""
else
    tmp_key="$KEY_DIR/.lakekeeper-encryption-key.txt.$$"
    if timeout 30 docker inspect --format '{{range .Config.Env}}{{if eq (index (split . "=") 0) "LAKEKEEPER__PG_ENCRYPTION_KEY"}}{{println (join (slice (split . "=") 1) "=")}}{{end}}{{end}}' lakekeeper > "$tmp_key" 2>/dev/null \
        && LC_ALL=C grep -q '[^[:space:]]' "$tmp_key" \
        && chmod 600 "$tmp_key"; then
        key_sha8="$(sha256sum "$tmp_key" | awk '{print substr($1,1,8)}')"
        pinned_key="$KEY_DIR/lakekeeper-encryption-key-${key_sha8}.txt"
        tmp_pinned="$KEY_DIR/.lakekeeper-encryption-key-${key_sha8}.txt.$$"
        if cp -f "$tmp_key" "$tmp_pinned" \
            && chmod 600 "$tmp_pinned" \
            && mv -f "$tmp_pinned" "$pinned_key" \
            && mv -f "$tmp_key" "$KEY_DIR/lakekeeper-encryption-key.txt"; then
            key_ok=true; key_reason=""
        else
            rm -f "$tmp_key" "$tmp_pinned"
            key_reason="mv key failed"
        fi
    else
        rm -f "$tmp_key"
        key_reason="extract or validate LAKEKEEPER__PG_ENCRYPTION_KEY failed"
    fi
fi
key_dur=$(( $(date +%s) - t0 ))
log "key_backup: ok=$key_ok sha8=${key_sha8:-none} dur=${key_dur}s ${key_reason:+reason=$key_reason}"

# --- 2b. Optional encrypted host-secrets archive into $KEY_DIR ---------------
if [ "$DRY_RUN" = 1 ]; then
    if [ -n "${PLATFORM_BACKUP_AGE_RECIPIENT:-}" ]; then
        say "tar host secret files | age -r <recipient> > $KEY_DIR/host-secrets-${DATE}.tar.age (chmod 600)"
        secrets_enc_status="dry_run_age"
    elif [ -n "${PLATFORM_BACKUP_GPG_RECIPIENT:-}" ]; then
        say "tar host secret files | gpg --encrypt -r <recipient> > $KEY_DIR/host-secrets-${DATE}.tar.gpg (chmod 600)"
        secrets_enc_status="dry_run_gpg"
    fi
elif [ -n "${PLATFORM_BACKUP_AGE_RECIPIENT:-}" ] || [ -n "${PLATFORM_BACKUP_GPG_RECIPIENT:-}" ]; then
    secret_inputs=()
    for candidate in \
        /root/dpf-whoscored-merge/.env \
        /root/dpf-whoscored-merge/configs/trino/password.db \
        /root/dpf-whoscored-merge/configs/seaweedfs/s3.config.json; do
        [ -f "$candidate" ] && secret_inputs+=("${candidate#/}")
    done
    if [ "${#secret_inputs[@]}" -eq 0 ]; then
        secrets_enc_status="no_secret_files_found"
    elif [ -n "${PLATFORM_BACKUP_AGE_RECIPIENT:-}" ] && command -v age >/dev/null 2>&1; then
        tmp_enc="$KEY_DIR/.host-secrets-${DATE}.tar.age.$$"
        if tar -cf - -C / "${secret_inputs[@]}" 2>/dev/null \
            | age -r "$PLATFORM_BACKUP_AGE_RECIPIENT" > "$tmp_enc" 2>/dev/null \
            && [ -s "$tmp_enc" ] \
            && chmod 600 "$tmp_enc" \
            && mv -f "$tmp_enc" "$KEY_DIR/host-secrets-${DATE}.tar.age"; then
            secrets_enc_status="ok_age"
        else
            rm -f "$tmp_enc"
            secrets_enc_status="failed_age"
        fi
    elif [ -n "${PLATFORM_BACKUP_GPG_RECIPIENT:-}" ] && command -v gpg >/dev/null 2>&1; then
        tmp_enc="$KEY_DIR/.host-secrets-${DATE}.tar.gpg.$$"
        if tar -cf - -C / "${secret_inputs[@]}" 2>/dev/null \
            | gpg --batch --yes --trust-model always --encrypt -r "$PLATFORM_BACKUP_GPG_RECIPIENT" > "$tmp_enc" 2>/dev/null \
            && [ -s "$tmp_enc" ] \
            && chmod 600 "$tmp_enc" \
            && mv -f "$tmp_enc" "$KEY_DIR/host-secrets-${DATE}.tar.gpg"; then
            secrets_enc_status="ok_gpg"
        else
            rm -f "$tmp_enc"
            secrets_enc_status="failed_gpg"
        fi
    else
        secrets_enc_status="cipher_tool_missing"
    fi
fi

# --- 3. Isolated Airflow metadbs (5 containers, bounded timeout) -------------
t0="$(date +%s)"
if [ "$DRY_RUN" = 1 ]; then
    for c in "${ISOLATED_PG_CONTAINERS[@]}"; do
        say "timeout $PG_DUMP_TIMEOUT docker exec -e PGOPTIONS='-c statement_timeout=600s' $c pg_dump -U airflow -d airflow -Fc -Z6 > $run_stage/$DATE/pg_isolated_${c}.dump"
        say "timeout $PG_DUMP_TIMEOUT docker exec -i $c pg_restore -f /dev/null < $run_stage/$DATE/pg_isolated_${c}.dump"
    done
    pg_isolated_ok=true; pg_isolated_reason=""
else
    iso_failed=""
    iso_total=0
    for c in "${ISOLATED_PG_CONTAINERS[@]}"; do
        out_dump="$day_stage/pg_isolated_${c}.dump"
        if ! timeout "$PG_DUMP_TIMEOUT" docker exec -e PGOPTIONS='-c statement_timeout=600s' "$c" \
            pg_dump -U airflow -d airflow -Fc -Z6 > "$out_dump" 2>>"$LOG"; then
            iso_failed="$c(pg_dump)"
            break
        fi
        sz="$(stat -c%s "$out_dump" 2>/dev/null || echo 0)"
        if [ "$sz" -lt 65536 ]; then
            iso_failed="$c(size=$sz<65536)"
            break
        fi
        if ! timeout "$PG_DUMP_TIMEOUT" docker exec -i "$c" \
            pg_restore -f /dev/null < "$out_dump" 2>>"$LOG"; then
            iso_failed="$c(pg_restore_verify)"
            break
        fi
        chmod 600 "$out_dump"
        iso_total=$((iso_total + sz))
        log "pg_isolated[$c]: ok bytes=$sz"
    done
    pg_isolated_bytes="$iso_total"
    if [ -z "$iso_failed" ]; then
        pg_isolated_ok=true; pg_isolated_reason=""
    else
        pg_isolated_reason="failed on $iso_failed"
    fi
fi
pg_isolated_dur=$(( $(date +%s) - t0 ))
log "pg_isolated: ok=$pg_isolated_ok bytes=$pg_isolated_bytes dur=${pg_isolated_dur}s ${pg_isolated_reason:+reason=$pg_isolated_reason}"

# --- 4. SeaweedFS Filer Metadata (filerldb2 LevelDB hot-copy) ----------------
t0="$(date +%s)"
if [ "$SKIP_FILER" = 1 ]; then
    filer_ok=true; filer_reason="skipped"
elif [ "$DRY_RUN" = 1 ]; then
    say "LevelDB hot-copy of $SEAWEEDFS_FILER_DIR (shards: pass1 *.ldb/*.sst -> CURRENT/MANIFEST/*.log -> pass2 *.ldb/*.sst + manifest check)"
    say "tar -cf - -C <stage_filer> . | gzip -1 > $run_stage/$DATE/filerldb2.tar.gz && gzip -t"
    filer_ok=true; filer_reason=""
else
    stage_filer="$run_stage/filer_out"
    mkdir -p "$stage_filer" && chmod 700 "$stage_filer"
    if [ ! -d "$SEAWEEDFS_FILER_DIR" ]; then
        filer_reason="filerldb2 dir missing: $SEAWEEDFS_FILER_DIR"
    else
        shard_failed=""
        shard_count=0
        shopt -s nullglob
        for shard_path in "$SEAWEEDFS_FILER_DIR"/*; do
            [ -d "$shard_path" ] || continue
            shard="$(basename "$shard_path")"
            dst_shard="$stage_filer/$shard"
            mkdir -p "$dst_shard" && chmod 700 "$dst_shard"

            # Pass 1: copy immutable SSTs (ignore files removed by concurrent compaction)
            for f in "$shard_path"/*.ldb "$shard_path"/*.sst; do
                cp -a "$f" "$dst_shard/" 2>/dev/null || true
            done
            # Copy CURRENT, MANIFEST-*, and active WAL *.log (skip LOCK and LOG*)
            for f in "$shard_path"/CURRENT "$shard_path"/MANIFEST-* "$shard_path"/*.log; do
                if ! cp -a "$f" "$dst_shard/" 2>>"$LOG"; then
                    shard_failed="$shard(copy_meta)"
                    break
                fi
            done
            [ -n "$shard_failed" ] && break
            # Pass 2: pick up any new SSTs created during metadata copy
            for f in "$shard_path"/*.ldb "$shard_path"/*.sst; do
                b="$(basename "$f")"
                [ -e "$dst_shard/$b" ] || cp -a "$f" "$dst_shard/" 2>/dev/null || true
            done

            if [ ! -s "$dst_shard/CURRENT" ]; then
                shard_failed="$shard(missing_CURRENT)"
                break
            fi
            cur_manifest="$(tr -d '\r\n' < "$dst_shard/CURRENT")"
            if [ -z "$cur_manifest" ] || [ ! -s "$dst_shard/$cur_manifest" ]; then
                shard_failed="$shard(missing_manifest:$cur_manifest)"
                break
            fi
            ssts=("$dst_shard"/*.ldb "$dst_shard"/*.sst)
            if [ "${#ssts[@]}" -eq 0 ]; then
                shard_failed="$shard(no_sst)"
                break
            fi
            shard_count=$((shard_count + 1))
        done
        shopt -u nullglob

        if [ -n "$shard_failed" ]; then
            filer_reason="shard check failed on $shard_failed"
        elif [ "$shard_count" -eq 0 ]; then
            filer_reason="no shards found in $SEAWEEDFS_FILER_DIR"
        else
            filer_out="$day_stage/filerldb2.tar.gz"
            if tar -cf - -C "$stage_filer" . 2>>"$LOG" | gzip -1 > "$filer_out" 2>>"$LOG" \
                && gzip -t "$filer_out" 2>>"$LOG"; then
                sz="$(stat -c%s "$filer_out" 2>/dev/null || echo 0)"
                if [ "$sz" -lt 1048576 ]; then
                    rm -f "$filer_out"
                    filer_reason="filerldb2.tar.gz too small ($sz B)"
                else
                    chmod 600 "$filer_out"
                    filer_ok=true; filer_bytes="$sz"; filer_reason=""
                fi
            else
                rm -f "$filer_out"
                filer_reason="tar/gzip failed for filerldb2"
            fi
        fi
    fi
fi
filer_dur=$(( $(date +%s) - t0 ))
log "seaweedfs_filer: ok=$filer_ok bytes=$filer_bytes dur=${filer_dur}s ${filer_reason:+reason=$filer_reason}"

# --- 5. Iceberg Metadata across bronze,silver,gold,ops (parallel workers) ----
t0="$(date +%s)"
if [ "$SKIP_METADATA" = 1 ]; then
    metadata_ok=true; metadata_reason="skipped"
elif [ "$DRY_RUN" = 1 ]; then
    say "timeout $METADATA_TIMEOUT docker exec -i -e PYTHONDONTWRITEBYTECODE=1 $METADATA_CONTAINER python3 - stream --namespaces bronze,silver,gold,ops --max-snapshots 1 --workers $METADATA_WORKERS < $META_HELPER > $run_stage/$DATE/iceberg-metadata.tar.gz"
    say "python3 $META_HELPER verify $run_stage/$DATE/iceberg-metadata.tar.gz"
    metadata_ok=true; metadata_reason=""
else
    meta_out="$day_stage/iceberg-metadata.tar.gz"
    if timeout "$METADATA_TIMEOUT" docker exec -i -e PYTHONDONTWRITEBYTECODE=1 "$METADATA_CONTAINER" \
        python3 - stream --namespaces bronze,silver,gold,ops --max-snapshots 1 --workers "$METADATA_WORKERS" \
        < "$META_HELPER" > "$meta_out" 2>>"$LOG" \
        && python3 "$META_HELPER" verify "$meta_out" 2>>"$LOG"; then
        chmod 600 "$meta_out"
        metadata_bytes="$(stat -c%s "$meta_out" 2>/dev/null || echo 0)"
        metadata_ok=true; metadata_reason=""
    else
        rm -f "$meta_out"
        metadata_reason="metadata stream or verify failed"
    fi
fi
metadata_dur=$(( $(date +%s) - t0 ))
log "iceberg_metadata: ok=$metadata_ok bytes=$metadata_bytes dur=${metadata_dur}s ${metadata_reason:+reason=$metadata_reason}"

# --- 6. Non-secret Host Configs (expanded topology, strict secret exclusion) -
t0="$(date +%s)"
if [ "$SKIP_CONFIGS" = 1 ]; then
    configs_ok=true; configs_reason="skipped"
elif [ "$DRY_RUN" = 1 ]; then
    say "tar -czf $run_stage/$DATE/configs.tar.gz (stack-recovery, deploy/*.yaml, prod.override.yaml, trino configs, systemd units, cron.d, watchdog scripts; excl secrets/certs/keys/tokens)"
    configs_ok=true; configs_reason=""
else
    cfg_stage="$run_stage/cfg_stage"
    mkdir -p \
        "$cfg_stage/stack-recovery" \
        "$cfg_stage/deploy-949" \
        "$cfg_stage/trino" \
        "$cfg_stage/deploy-contours" \
        "$cfg_stage/systemd" \
        "$cfg_stage/cron.d" \
        "$cfg_stage/watchdog-code"
    cp -a /root/stack-recovery/*.yaml "$cfg_stage/stack-recovery/" 2>/dev/null || true
    if [ -f /root/whoscored-954-runtime/deploy-949/prod.override.yaml ]; then
        cp -a /root/whoscored-954-runtime/deploy-949/prod.override.yaml "$cfg_stage/deploy-949/"
    fi
    if [ -d /root/dpf-whoscored-merge/configs/trino ]; then
        tar -cf - -C /root/dpf-whoscored-merge/configs/trino \
            --exclude='certs' \
            --exclude='password.db*' \
            --exclude='*.key' \
            --exclude='*.jks' \
            --exclude='*.pem' \
            --exclude='*.p12' \
            --exclude='*.env*' \
            --exclude='*secret*' \
            --exclude='*token*' \
            . | tar -xf - -C "$cfg_stage/trino"
    fi
    if [ -d /root/data-platform-football/deploy ]; then
        tar -cf - -C /root/data-platform-football/deploy \
            --exclude='*.env*' \
            --exclude='*secret*' \
            --exclude='*token*' \
            --exclude='*.key' \
            --exclude='*.pem' \
            --exclude='__pycache__' \
            . | tar -xf - -C "$cfg_stage/deploy-contours"
    fi
    for unit in /etc/systemd/system/fotmob-meter-receiver*.service /etc/systemd/system/fotmob-meter-receiver*.timer; do
        [ -f "$unit" ] || continue
        grep -Ev "(PASSWORD|SECRET|TOKEN|KEY=|PASS=)" "$unit" > "$cfg_stage/systemd/$(basename "$unit")" || true
    done
    for cf in /etc/cron.d/*; do
        [ -f "$cf" ] || continue
        grep -Ev "(PASSWORD|SECRET|TOKEN|KEY=|PASS=)" "$cf" > "$cfg_stage/cron.d/$(basename "$cf")" || true
    done
    for wf in /root/watchdog/*.py /root/watchdog/*.sh; do
        [ -f "$wf" ] || continue
        b="$(basename "$wf")"
        case "$b" in
            *secret*|*token*|*key*|*.env*) continue ;;
        esac
        cp -a "$wf" "$cfg_stage/watchdog-code/$b" 2>/dev/null || true
    done
    crontab -l 2>/dev/null | grep -Ev "(PASSWORD|SECRET|TOKEN|KEY=|PASS=)" > "$cfg_stage/crontab.safe.txt" || true
    cfg_out="$day_stage/configs.tar.gz"
    if tar -czf "$cfg_out" -C "$cfg_stage" . 2>>"$LOG" \
        && tar -tzf "$cfg_out" >/dev/null 2>>"$LOG"; then
        chmod 600 "$cfg_out"
        configs_bytes="$(stat -c%s "$cfg_out" 2>/dev/null || echo 0)"
        configs_ok=true; configs_reason=""
    else
        rm -f "$cfg_out"
        configs_reason="configs archive or verify failed"
    fi
fi
configs_dur=$(( $(date +%s) - t0 ))
log "configs: ok=$configs_ok bytes=$configs_bytes dur=${configs_dur}s ${configs_reason:+reason=$configs_reason}"

# --- 7. Per-date backup_meta.json, Publish & SHA256SUMS ----------------------
if [ "$DRY_RUN" = 1 ]; then
    say "write $run_stage/$DATE/backup_meta.json (pins key_sha256_prefix per backup date)"
    say "(cd $run_stage/$DATE && sha256sum * > SHA256SUMS && chmod 600 SHA256SUMS)"
    say "atomic publish -> $DEST/$DATE"
    say "$OFFSITE_HELPER --dry-run"
    rc=0
    "$OFFSITE_HELPER" --dry-run || true
    offsite_status="dry_run"
    log "=== platform backup $DATE end (dry-run rc=0) ==="
    exit 0
fi

local_all_ok=false
if [ "$pg_main_ok" = true ] \
    && [ "$key_ok" = true ] \
    && [ "$pg_isolated_ok" = true ] \
    && [ "$filer_ok" = true ] \
    && [ "$metadata_ok" = true ] \
    && [ "$configs_ok" = true ]; then
    local_all_ok=true
fi

if [ "$local_all_ok" = true ]; then
    dbs_json="$(printf '"%s",' "${MAIN_DBS[@]}")"
    dbs_json="[${dbs_json%,}]"
    printf '{\n  "date": "%s",\n  "created_at": "%s",\n  "key_sha256_prefix": "%s",\n  "key_archive_file": "lakekeeper-encryption-key-%s.txt",\n  "main_dbs": %s\n}\n' \
        "$DATE" "$(date -u +'%FT%TZ')" "$(json_esc "$key_sha8")" "$(json_esc "$key_sha8")" "$dbs_json" \
        > "$day_stage/backup_meta.json"
    chmod 600 "$day_stage/backup_meta.json"

    if (cd "$day_stage" && sha256sum -- * > SHA256SUMS && chmod 600 SHA256SUMS && sha256sum -c SHA256SUMS >/dev/null 2>>"$LOG"); then
        rm -rf -- "$DEST/$DATE.old"
        if [ -d "$DEST/$DATE" ]; then
            mv "$DEST/$DATE" "$DEST/$DATE.old"
        fi
        if mv "$day_stage" "$DEST/$DATE"; then
            rm -rf -- "$DEST/$DATE.old"
            chmod 700 "$DEST/$DATE"
            rc=0
            log "published $DEST/$DATE with verified SHA256SUMS and backup_meta.json"
        else
            if [ -d "$DEST/$DATE.old" ] && [ ! -d "$DEST/$DATE" ]; then
                mv "$DEST/$DATE.old" "$DEST/$DATE" || true
            fi
            log "ERROR: atomic publish of $DEST/$DATE failed"
        fi
    else
        log "ERROR: SHA256SUMS generation/check failed"
    fi
else
    log "publish skipped: one or more local backup sections failed"
fi

# --- 8. Offsite Sync Hook (bounded timeout) ----------------------------------
t0="$(date +%s)"
if [ "$rc" = 0 ]; then
    offsite_out="$(timeout "$OFFSITE_TIMEOUT" "$OFFSITE_HELPER" 2>&1)"
    offsite_rc=$?
    [ -n "$offsite_out" ] && log "offsite_sync: $offsite_out"
    if [ "$offsite_rc" = 0 ]; then
        offsite_status="ok"
        offsite_reason=""
    elif [ "$offsite_rc" = 10 ]; then
        offsite_status="not_configured"
        offsite_reason="offsite config absent; local backup preserved"
    else
        offsite_status="failed"
        offsite_reason="offsite sync exited rc=$offsite_rc"
        rc="$offsite_rc"
    fi
else
    offsite_status="skipped"
    offsite_reason="local backup did not succeed"
fi
offsite_dur=$(( $(date +%s) - t0 ))

# --- 9. Rotation (only when local publish succeeded) -------------------------
if [ "$local_all_ok" = true ] && { [ "$DEST" = "/root/backups/platform" ] || [ -n "${PLATFORM_BACKUP_DEST:-}" ]; }; then
    deleted=0
    cutoff="$(date -u -d "-${KEEP_DAYS} days" +%F 2>/dev/null || true)"
    if [ -n "$cutoff" ]; then
        for d in "$DEST"/[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]; do
            [ -d "$d" ] || continue
            bname="$(basename "$d")"
            if [[ "$bname" < "$cutoff" ]]; then
                rm -rf -- "$d" && deleted=$((deleted + 1))
            fi
        done
        log "rotation: removed $deleted dir(s) older than $KEEP_DAYS days (cutoff=$cutoff)"
    fi
else
    log "rotation skipped"
fi

log "=== platform backup $DATE end rc=$rc ==="
exit "$rc"
