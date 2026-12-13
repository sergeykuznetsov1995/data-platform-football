#!/usr/bin/env bash
# Weekly/on-demand isolated restore drill for platform backups.
# Verifies:
#   1) SHA256SUMS + date-pinned Lakekeeper encryption key (backup_meta.json / content-addressed key)
#   2) Isolated Postgres restore of lakekeeper, main airflow, superset, fotmob-airflow + TOC/stream verification of ALL remaining main & isolated dumps
#   3) Isolated Lakekeeper boot using restored DB + matched encryption key
#   4) Multi-namespace (bronze,silver,gold,ops) read-only Iceberg StaticTable readback against S3
#   5) SeaweedFS filerldb2.tar.gz LevelDB MANIFEST active-SST parser check + optional isolated filer boot check
#
# All ephemeral drill containers run with bounded memory, shm-size, and pids-limit.
# Never touches production DBs, production Lakekeeper, or production S3 objects.
set -uo pipefail
umask 077

DEST="${PLATFORM_BACKUP_DEST:-/root/backups/platform}"
KEY_DIR="${PLATFORM_BACKUP_KEY_DIR:-/root/backups/platform-keys}"
LOG="${PLATFORM_DRILL_LOG:-/root/watchdog/platform_restore_drill.log}"
PG_IMAGE="${PLATFORM_DRILL_PG_IMAGE:-postgres:16-alpine}"
LK_IMAGE="${PLATFORM_DRILL_LK_IMAGE:-quay.io/lakekeeper/catalog:v0.13.0}"
SEAWEED_IMAGE="${PLATFORM_DRILL_SEAWEED_IMAGE:-chrislusf/seaweedfs:4.36}"
METADATA_CONTAINER="${PLATFORM_DRILL_METADATA_CONTAINER:-airflow-scheduler}"
CMD_TIMEOUT="${PLATFORM_DRILL_CMD_TIMEOUT:-1200}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
META_HELPER="${PLATFORM_BACKUP_META_HELPER:-$SCRIPT_DIR/platform_backup_metadata.py}"
VERIFY_TABLE_HELPER="${PLATFORM_DRILL_TABLE_HELPER:-$SCRIPT_DIR/platform_restore_verify_table.py}"

DRY_RUN=0
TARGET_DATE=""
ALLOW_LEGACY_UNPINNED_KEY=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=1 ;;
        --allow-legacy-unpinned-key) ALLOW_LEGACY_UNPINNED_KEY=1 ;;
        --date)
            shift
            [ "$#" -gt 0 ] || { echo "--date requires YYYY-MM-DD" >&2; exit 2; }
            TARGET_DATE="$1"
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
    shift
done

rc=1
drill_date=""
started_at="$(date -u +'%FT%TZ')"

manifest_ok=false; manifest_dur=0; manifest_reason="not_run"
pg_ok=false;       pg_dur=0;       pg_reason="not_run"
lk_ok=false;       lk_dur=0;       lk_reason="not_run"
iceberg_ok=false;  iceberg_dur=0;  iceberg_reason="not_run"
filer_ok=false;    filer_dur=0;    filer_reason="not_run"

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
    payload="$(printf '{\n  "date": "%s",\n  "started_at": "%s",\n  "finished_at": "%s",\n  "rc": %d,\n  "checks": {\n    "manifest_and_key": {"ok": %s, "duration_sec": %d, "reason": "%s"},\n    "pg_restore": {"ok": %s, "duration_sec": %d, "reason": "%s"},\n    "lakekeeper_boot": {"ok": %s, "duration_sec": %d, "reason": "%s"},\n    "iceberg_readback": {"ok": %s, "duration_sec": %d, "reason": "%s"},\n    "filer_unpack": {"ok": %s, "duration_sec": %d, "reason": "%s"}\n  }\n}\n' \
        "$(json_esc "$drill_date")" "$started_at" "$finished" "$rc" \
        "$manifest_ok" "$manifest_dur" "$(json_esc "$manifest_reason")" \
        "$pg_ok" "$pg_dur" "$(json_esc "$pg_reason")" \
        "$lk_ok" "$lk_dur" "$(json_esc "$lk_reason")" \
        "$iceberg_ok" "$iceberg_dur" "$(json_esc "$iceberg_reason")" \
        "$filer_ok" "$filer_dur" "$(json_esc "$filer_reason")")"

    if [ "$DRY_RUN" = 1 ]; then
        echo "  \$ cat > $DEST/restore_drill_last.json <<EOF"
        echo "$payload"
        echo "  EOF"
        return 0
    fi
    [ -d "$DEST" ] || return 0
    local tmp="$DEST/.restore_drill_last.json.$$"
    if printf '%s' "$payload" > "$tmp" 2>/dev/null && chmod 600 "$tmp" && mv -f "$tmp" "$DEST/restore_drill_last.json"; then
        log "restore_drill_last.json updated: rc=$rc date=$drill_date"
    else
        rm -f "$tmp"
        log "ERROR: failed to write $DEST/restore_drill_last.json"
    fi
}

if [ -z "$TARGET_DATE" ]; then
    if [ -f "$DEST/last.json" ]; then
        TARGET_DATE="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["date"] if d.get("rc")==0 else "")' "$DEST/last.json" 2>/dev/null || true)"
    fi
    if [ -z "$TARGET_DATE" ] && [ "$DRY_RUN" = 1 ]; then
        TARGET_DATE="$(date -u +%F)"
    fi
fi
drill_date="$TARGET_DATE"

if [ "$DRY_RUN" = 1 ]; then
    BACKUP_DIR="$DEST/$drill_date"
    say "flock -n $DEST/.restore_drill.lock"
    say "1) manifest_and_key: (cd $BACKUP_DIR && sha256sum -c SHA256SUMS) + verify pinned key from backup_meta.json / $KEY_DIR (mode 600)"
    say "2) pg_restore: isolated $PG_IMAGE (--memory=2g --shm-size=256m --pids-limit=512) -> restore lakekeeper, main_airflow, superset, fotmob_airflow + verify TOC/stream of all pg_main_*.dump & pg_isolated_*.dump"
    say "3) lakekeeper_boot: isolated $LK_IMAGE (--memory=1g --pids-limit=512) -> /health + /management/v1/warehouse + /namespaces/bronze/tables"
    say "4) iceberg_readback: verify iceberg-metadata.tar.gz + multi-namespace StaticTable readback (bronze,silver,gold,ops) via $METADATA_CONTAINER"
    say "5) filer_unpack: gzip -t + LevelDB MANIFEST-* active SST check via $VERIFY_TABLE_HELPER --verify-leveldb + isolated filer boot check"
    manifest_ok=true; manifest_reason=""
    pg_ok=true; pg_reason=""
    lk_ok=true; lk_reason=""
    iceberg_ok=true; iceberg_reason=""
    filer_ok=true; filer_reason=""
    rc=0
    write_last
    exit 0
fi

[ -d "$DEST" ] || { echo "Backup dir missing: $DEST" >&2; exit 1; }
[ -n "$drill_date" ] || { echo "No successful backup date found in $DEST/last.json" >&2; exit 1; }
BACKUP_DIR="$DEST/$drill_date"
[ -d "$BACKUP_DIR" ] || { echo "Backup date directory missing: $BACKUP_DIR" >&2; exit 1; }

exec 9>"$DEST/.restore_drill.lock" || exit 1
flock -n 9 || { echo "restore drill already running" >&2; exit 1; }

stage="$(mktemp -d "$DEST/.drill.XXXXXX")" || exit 1
DRILL_NET="dpf-drill-net-$$"
DRILL_PG="dpf-drill-pg-$$"
DRILL_LK="dpf-drill-lk-$$"
DRILL_FILER="dpf-drill-filer-$$"

cleanup() {
    docker rm -fv "$DRILL_FILER" >/dev/null 2>&1 || true
    docker rm -fv "$DRILL_LK" >/dev/null 2>&1 || true
    docker rm -fv "$DRILL_PG" >/dev/null 2>&1 || true
    docker network rm "$DRILL_NET" >/dev/null 2>&1 || true
    rm -rf -- "$stage"
    write_last
}
trap cleanup EXIT

log "=== restore drill start date=$drill_date ==="

# --- 1. Manifest & date-pinned encryption key check -------------------------
t0="$(date +%s)"
expected_sha8=""
if [ -f "$BACKUP_DIR/backup_meta.json" ]; then
    expected_sha8="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d.get("key_sha256_prefix","") if d.get("date")==sys.argv[2] else "")' "$BACKUP_DIR/backup_meta.json" "$drill_date" 2>/dev/null || true)"
fi
if [ -z "$expected_sha8" ] && [ -f "$DEST/last.json" ]; then
    expected_sha8="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d.get("sections",{}).get("key_backup",{}).get("sha256_prefix","") if d.get("date")==sys.argv[2] else "")' "$DEST/last.json" "$drill_date" 2>/dev/null || true)"
fi

key_file="$KEY_DIR/lakekeeper-encryption-key.txt"
if [ -n "$expected_sha8" ] && [ -f "$KEY_DIR/lakekeeper-encryption-key-${expected_sha8}.txt" ]; then
    key_file="$KEY_DIR/lakekeeper-encryption-key-${expected_sha8}.txt"
fi

if ! (cd "$BACKUP_DIR" && sha256sum -c SHA256SUMS >/dev/null 2>>"$LOG"); then
    manifest_reason="SHA256SUMS verification failed"
elif [ ! -f "$key_file" ]; then
    manifest_reason="encryption key file missing ($key_file)"
elif [ "$(stat -c '%a' "$key_file" 2>/dev/null || echo 000)" != "600" ]; then
    manifest_reason="encryption key permissions must be 600"
elif ! LC_ALL=C grep -q '[^[:space:]]' "$key_file"; then
    manifest_reason="encryption key file empty"
elif [ -z "$expected_sha8" ] && [ "$ALLOW_LEGACY_UNPINNED_KEY" != 1 ]; then
    manifest_reason="no pinned key_sha256_prefix found for $drill_date (backup_meta.json missing; pass --allow-legacy-unpinned-key for legacy backups)"
else
    actual_sha8="$(sha256sum "$key_file" | awk '{print substr($1,1,8)}')"
    if [ -n "$expected_sha8" ] && [ "$actual_sha8" != "$expected_sha8" ]; then
        manifest_reason="encryption key sha256 prefix mismatch ($actual_sha8 != $expected_sha8)"
    else
        manifest_ok=true
        manifest_reason=""
    fi
fi
manifest_dur=$(( $(date +%s) - t0 ))
log "manifest_and_key: ok=$manifest_ok dur=${manifest_dur}s ${manifest_reason:+reason=$manifest_reason}"

# --- 2. Isolated Postgres restore + full dump stream/TOC verification -------
t0="$(date +%s)"
if ! docker image inspect "$PG_IMAGE" >/dev/null 2>&1; then
    pg_reason="local image $PG_IMAGE missing"
elif ! docker network create "$DRILL_NET" >/dev/null 2>>"$LOG"; then
    pg_reason="failed to create isolated network $DRILL_NET"
elif ! docker run -d --name "$DRILL_PG" --network "$DRILL_NET" \
    --memory=2g --memory-swap=2g --shm-size=256m --pids-limit=512 \
    -e POSTGRES_PASSWORD=drill_ephemeral_pw \
    "$PG_IMAGE" \
    -c fsync=off -c synchronous_commit=off -c full_page_writes=off \
    -c maintenance_work_mem=256MB -c max_wal_size=4GB >/dev/null 2>>"$LOG"; then
    pg_reason="failed to start $DRILL_PG"
else
    ready=0
    for _ in $(seq 1 30); do
        if docker exec "$DRILL_PG" pg_isready -U postgres >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 1
    done
    if [ "$ready" != 1 ]; then
        pg_reason="postgres readiness timeout"
    else
        sql_init="
CREATE ROLE lakekeeper WITH LOGIN SUPERUSER PASSWORD 'drill_lk_pw';
CREATE ROLE superset WITH LOGIN SUPERUSER;
CREATE ROLE airflow WITH LOGIN SUPERUSER;
CREATE ROLE keycloak WITH LOGIN SUPERUSER;
CREATE ROLE openmetadata WITH LOGIN SUPERUSER;
CREATE ROLE openmetadata_user WITH LOGIN SUPERUSER;
CREATE ROLE hive WITH LOGIN SUPERUSER;
CREATE DATABASE lakekeeper OWNER lakekeeper;
CREATE DATABASE main_airflow OWNER airflow;
CREATE DATABASE superset OWNER superset;
CREATE DATABASE fotmob_airflow OWNER airflow;
"
        if ! timeout 60 docker exec -i "$DRILL_PG" psql -U postgres -v ON_ERROR_STOP=1 <<<"$sql_init" >>"$LOG" 2>&1; then
            pg_reason="failed to initialize roles/databases"
        elif ! timeout "$CMD_TIMEOUT" docker exec -i "$DRILL_PG" pg_restore -U postgres -d lakekeeper --exit-on-error < "$BACKUP_DIR/pg_main_lakekeeper.dump" 2>>"$LOG"; then
            pg_reason="pg_restore failed for lakekeeper"
        elif ! timeout "$CMD_TIMEOUT" docker exec -i "$DRILL_PG" pg_restore -U postgres -d main_airflow --no-owner --no-acl --exit-on-error < "$BACKUP_DIR/pg_main_airflow.dump" 2>>"$LOG"; then
            pg_reason="pg_restore failed for pg_main_airflow.dump"
        elif ! timeout "$CMD_TIMEOUT" docker exec -i "$DRILL_PG" pg_restore -U postgres -d superset --no-owner --no-acl --exit-on-error < "$BACKUP_DIR/pg_main_superset.dump" 2>>"$LOG"; then
            pg_reason="pg_restore failed for superset"
        elif ! timeout "$CMD_TIMEOUT" docker exec -i "$DRILL_PG" pg_restore -U postgres -d fotmob_airflow --no-owner --no-acl --exit-on-error < "$BACKUP_DIR/pg_isolated_fotmob-airflow-metadb.dump" 2>>"$LOG"; then
            pg_reason="pg_restore failed for fotmob_airflow"
        else
            dump_verify_failed=""
            shopt -s nullglob
            for dump_path in "$BACKUP_DIR"/pg_main_*.dump "$BACKUP_DIR"/pg_isolated_*.dump; do
                dump_base="$(basename "$dump_path")"
                if ! timeout "$CMD_TIMEOUT" docker exec -i "$DRILL_PG" pg_restore -f /dev/null < "$dump_path" 2>>"$LOG"; then
                    dump_verify_failed="$dump_base(stream)"
                    break
                fi
                if [[ "$dump_base" == pg_isolated_*.dump ]] || [ "$dump_base" = "pg_main_airflow.dump" ]; then
                    toc="$(timeout 60 docker exec -i "$DRILL_PG" pg_restore -l < "$dump_path" 2>>"$LOG" || true)"
                    if ! grep -q " TABLE .* dag_run " <<<"$toc" || ! grep -q " TABLE .* task_instance " <<<"$toc"; then
                        dump_verify_failed="$dump_base(missing_airflow_tables)"
                        break
                    fi
                fi
            done
            shopt -u nullglob

            if [ -n "$dump_verify_failed" ]; then
                pg_reason="dump verification failed on $dump_verify_failed"
            else
                lk_counts="$(docker exec "$DRILL_PG" psql -U postgres -d lakekeeper -Atc "SELECT (SELECT count(*) FROM warehouse) || ' ' || (SELECT count(*) FROM tabular WHERE deleted_at IS NULL) || ' ' || (SELECT count(*) FROM table_snapshot);" 2>/dev/null || echo "")"
                ma_counts="$(docker exec "$DRILL_PG" psql -U postgres -d main_airflow -Atc "SELECT (SELECT count(*) FROM dag_run) || ' ' || (SELECT count(*) FROM task_instance);" 2>/dev/null || echo "")"
                sup_cnt="$(docker exec "$DRILL_PG" psql -U postgres -d superset -Atc "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';" 2>/dev/null || echo 0)"
                fm_counts="$(docker exec "$DRILL_PG" psql -U postgres -d fotmob_airflow -Atc "SELECT (SELECT count(*) FROM dag_run) || ' ' || (SELECT count(*) FROM task_instance);" 2>/dev/null || echo "")"
                read -r wh_cnt tab_cnt snap_cnt <<<"${lk_counts:-0 0 0}"
                read -r ma_dr ma_ti <<<"${ma_counts:-0 0}"
                read -r dr_cnt ti_cnt <<<"${fm_counts:-0 0}"
                if [ "${wh_cnt:-0}" -lt 1 ] || [ "${tab_cnt:-0}" -lt 200 ] || [ "${snap_cnt:-0}" -lt 1000 ]; then
                    pg_reason="lakekeeper row checks low (wh=$wh_cnt tab=$tab_cnt snap=$snap_cnt)"
                elif [ "${ma_dr:-0}" -lt 10 ] || [ "${ma_ti:-0}" -lt 50 ]; then
                    pg_reason="main_airflow counts low (dag_run=$ma_dr ti=$ma_ti)"
                elif [ "${sup_cnt:-0}" -lt 10 ]; then
                    pg_reason="superset tables low ($sup_cnt)"
                elif [ "${dr_cnt:-0}" -lt 1000 ] || [ "${ti_cnt:-0}" -lt 10000 ]; then
                    pg_reason="fotmob_airflow counts low (dag_run=$dr_cnt ti=$ti_cnt)"
                else
                    pg_ok=true
                    pg_reason=""
                    log "pg_restore counts: lakekeeper(wh=$wh_cnt tab=$tab_cnt snap=$snap_cnt) main_airflow(dag_run=$ma_dr ti=$ma_ti) superset(tables=$sup_cnt) fotmob(dag_run=$dr_cnt ti=$ti_cnt)"
                fi
            fi
        fi
    fi
fi
pg_dur=$(( $(date +%s) - t0 ))
log "pg_restore: ok=$pg_ok dur=${pg_dur}s ${pg_reason:+reason=$pg_reason}"

# --- 3. Isolated Lakekeeper boot + decryption check -------------------------
t0="$(date +%s)"
if [ "$pg_ok" != true ] || [ "$manifest_ok" != true ]; then
    lk_reason="skipped due to earlier failure"
elif ! docker image inspect "$LK_IMAGE" >/dev/null 2>&1; then
    lk_reason="local image $LK_IMAGE missing"
else
    lk_env="$stage/lk.env"
    {
        printf 'LAKEKEEPER__PG_DATABASE_URL_READ=postgresql://lakekeeper:drill_lk_pw@%s:5432/lakekeeper\n' "$DRILL_PG"
        printf 'LAKEKEEPER__PG_DATABASE_URL_WRITE=postgresql://lakekeeper:drill_lk_pw@%s:5432/lakekeeper\n' "$DRILL_PG"
        printf 'LAKEKEEPER__PG_ENCRYPTION_KEY=%s\n' "$(tr -d '\r\n' < "$key_file")"
    } > "$lk_env"
    chmod 600 "$lk_env"
    if ! docker run -d --name "$DRILL_LK" --network "$DRILL_NET" \
        --memory=1g --memory-swap=1g --pids-limit=512 \
        --env-file "$lk_env" \
        "$LK_IMAGE" serve >/dev/null 2>>"$LOG"; then
        rm -f "$lk_env"
        lk_reason="failed to start $DRILL_LK"
    else
        rm -f "$lk_env"
        lk_ip="$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$DRILL_LK" 2>/dev/null || true)"
        if [ -z "$lk_ip" ]; then
            lk_reason="could not determine $DRILL_LK IP"
        else
            lk_ready=0
            for _ in $(seq 1 30); do
                if curl -sf "http://${lk_ip}:8181/health" >/dev/null 2>&1; then
                    lk_ready=1
                    break
                fi
                sleep 1
            done
            if [ "$lk_ready" != 1 ]; then
                lk_reason="lakekeeper health timeout"
            else
                wh_json="$stage/wh.json"
                cfg_json="$stage/cfg.json"
                tbl_json="$stage/tbl.json"
                if ! curl -sf "http://${lk_ip}:8181/management/v1/warehouse" > "$wh_json" 2>>"$LOG"; then
                    lk_reason="management warehouse query failed"
                elif ! curl -sf "http://${lk_ip}:8181/catalog/v1/config?warehouse=football" > "$cfg_json" 2>>"$LOG"; then
                    lk_reason="catalog config query failed"
                else
                    prefix="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print((d.get("overrides") or {}).get("prefix") or (d.get("defaults") or {}).get("prefix") or "")' "$cfg_json" 2>/dev/null || true)"
                    if [ -z "$prefix" ]; then
                        lk_reason="missing catalog prefix in config"
                    elif ! curl -sf "http://${lk_ip}:8181/catalog/v1/${prefix}/namespaces/bronze/tables" > "$tbl_json" 2>>"$LOG"; then
                        lk_reason="catalog bronze tables query failed"
                    else
                        check_out="$(python3 - "$wh_json" "$tbl_json" <<'PY'
import json, sys
whs = json.load(open(sys.argv[1])).get("warehouses", [])
active = [w for w in whs if w.get("name") == "football" and w.get("status") == "active"]
tables = json.load(open(sys.argv[2])).get("identifiers", [])
if not active:
    raise SystemExit("warehouse football not active")
if len(tables) < 100:
    raise SystemExit(f"bronze table count too low: {len(tables)}")
print(f"warehouses={len(whs)} bronze_tables={len(tables)}")
PY
)"
                        if [ $? -eq 0 ]; then
                            lk_ok=true
                            lk_reason=""
                            log "lakekeeper_boot verified: $check_out"
                        else
                            lk_reason="lakekeeper warehouse/table validation failed"
                        fi
                    fi
                fi
            fi
        fi
    fi
fi
lk_dur=$(( $(date +%s) - t0 ))
log "lakekeeper_boot: ok=$lk_ok dur=${lk_dur}s ${lk_reason:+reason=$lk_reason}"

# --- 4. Multi-namespace Iceberg metadata verify + StaticTable readback ------
t0="$(date +%s)"
if ! python3 "$META_HELPER" verify "$BACKUP_DIR/iceberg-metadata.tar.gz" >>"$LOG" 2>&1; then
    iceberg_reason="iceberg-metadata archive verify failed"
else
    samples_dir="$stage/samples"
    samples_json="$stage/samples.json"
    if ! python3 "$VERIFY_TABLE_HELPER" \
        --select-samples "$BACKUP_DIR/iceberg-metadata.tar.gz" \
        --out-dir "$samples_dir" \
        --namespaces bronze,silver,gold,ops > "$samples_json" 2>>"$LOG"; then
        iceberg_reason="could not select namespace samples from iceberg-metadata"
    else
        sample_failed=""
        verified_ns=0
        while IFS=$'\t' read -r ns sample_tbl sample_snap sample_file; do
            [ -n "$sample_tbl" ] || continue
            readback_out="$(timeout 120 docker exec -i -e PYTHONDONTWRITEBYTECODE=1 "$METADATA_CONTAINER" \
                python3 -c "$(cat "$VERIFY_TABLE_HELPER")" \
                --expected-snapshot "$sample_snap" \
                --table-name "$sample_tbl" \
                < "$sample_file" 2>>"$LOG")"
            if [ $? -eq 0 ] && python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d.get("ok") is True and d.get("sample_rows",0) > 0' "$readback_out" 2>/dev/null; then
                verified_ns=$((verified_ns + 1))
                log "iceberg_readback[$ns] verified: $readback_out"
            else
                sample_failed="$ns($sample_tbl)"
                break
            fi
        done < <(python3 -c 'import json,sys; [print(f"{s[\"namespace\"]}\t{s[\"table\"]}\t{s[\"snapshot_id\"]}\t{s[\"metadata_file\"]}") for s in json.load(open(sys.argv[1]))]' "$samples_json")

        if [ -n "$sample_failed" ]; then
            iceberg_reason="StaticTable readback failed on $sample_failed"
        elif [ "$verified_ns" -lt 4 ]; then
            iceberg_reason="expected 4 namespace samples (bronze,silver,gold,ops), verified $verified_ns"
        else
            iceberg_ok=true
            iceberg_reason=""
        fi
    fi
fi
iceberg_dur=$(( $(date +%s) - t0 ))
log "iceberg_readback: ok=$iceberg_ok dur=${iceberg_dur}s ${iceberg_reason:+reason=$iceberg_reason}"

# --- 5. SeaweedFS filerldb2.tar.gz LevelDB MANIFEST active-SST + boot check -
t0="$(date +%s)"
if ! gzip -t "$BACKUP_DIR/filerldb2.tar.gz" 2>>"$LOG"; then
    filer_reason="gzip -t failed for filerldb2.tar.gz"
elif ! filer_summary="$(python3 "$VERIFY_TABLE_HELPER" --verify-leveldb "$BACKUP_DIR/filerldb2.tar.gz" --min-shards 8 2>>"$LOG")"; then
    filer_reason="filerldb2 LevelDB MANIFEST active-SST check failed"
else
    filer_boot_failed=""
    if ! docker image inspect "$SEAWEED_IMAGE" >/dev/null 2>&1; then
        filer_boot_failed="local_image_missing:$SEAWEED_IMAGE"
    else
        filer_dir="$stage/filerldb2_boot"
        mkdir -p "$filer_dir" && chmod 700 "$filer_dir"
        if ! tar -xzf "$BACKUP_DIR/filerldb2.tar.gz" -C "$filer_dir" 2>>"$LOG"; then
            filer_boot_failed="unpack_failed"
        else
            cat > "$stage/filer.toml" <<'EOF'
[leveldb2]
enabled = true
dir = "/data/filerldb2"
partition_count = 8
EOF
            chmod 644 "$stage/filer.toml"
            chown -R 1000:1000 "$filer_dir" 2>/dev/null || chmod -R a+rX,u+w "$filer_dir"
            if ! docker run -d --name "$DRILL_FILER" --network "$DRILL_NET" \
                --memory=512m --memory-swap=512m --pids-limit=256 \
                -v "$filer_dir:/data/filerldb2" \
                -v "$stage/filer.toml:/etc/seaweedfs/filer.toml:ro" \
                "$SEAWEED_IMAGE" filer -port=8888 -ip=127.0.0.1 >/dev/null 2>>"$LOG"; then
                filer_boot_failed="container_start_failed"
            else
                filer_ready=0
                for _ in $(seq 1 20); do
                    state_running="$(docker inspect -f '{{.State.Running}}' "$DRILL_FILER" 2>/dev/null || echo false)"
                    if [ "$state_running" != "true" ]; then
                        break
                    fi
                    if docker logs "$DRILL_FILER" 2>&1 | grep -Eq "Start Seaweed Filer|listening on"; then
                        filer_ready=1
                        break
                    fi
                    sleep 1
                done
                docker rm -fv "$DRILL_FILER" >/dev/null 2>&1 || true
                if [ "$filer_ready" != 1 ]; then
                    filer_boot_failed="leveldb2_open_failed"
                fi
            fi
        fi
    fi

    if [ -n "$filer_boot_failed" ]; then
        filer_reason="isolated SeaweedFS filer boot check failed: $filer_boot_failed"
    else
        filer_ok=true
        filer_reason=""
        log "filer_unpack verified: $filer_summary"
    fi
fi
filer_dur=$(( $(date +%s) - t0 ))
log "filer_unpack: ok=$filer_ok dur=${filer_dur}s ${filer_reason:+reason=$filer_reason}"

if [ "$manifest_ok" = true ] && [ "$pg_ok" = true ] && [ "$lk_ok" = true ] && [ "$iceberg_ok" = true ] && [ "$filer_ok" = true ]; then
    rc=0
fi

log "=== restore drill end date=$drill_date rc=$rc ==="
exit "$rc"
