#!/usr/bin/env bash
# Pluggable offsite replication helper for platform backups.
# Exit codes:
#   0  - offsite sync succeeded (or dry-run)
#   10 - offsite target not configured (missing config file); local backup remains valid
#   2  - offsite config invalid / unsafe (co-located keys or unquiesced raw volume sync)
#   >0 - offsite sync failed (transport error)
set -uo pipefail

CONF="${PLATFORM_OFFSITE_CONF:-/etc/dpf-backup/offsite.conf}"
SRC_DIR="${PLATFORM_BACKUP_DEST:-/root/backups/platform}"
KEY_DIR="${PLATFORM_BACKUP_KEY_DIR:-/root/backups/platform-keys}"
SEAWEEDFS_DATA_DIR="${SEAWEEDFS_DATA_DIR:-/var/lib/docker/volumes/seaweedfs_data/_data}"
CMD_TIMEOUT="${OFFSITE_CMD_TIMEOUT:-3600}"

DRY_RUN=0
if [ "${1:-}" = "--dry-run" ]; then
    DRY_RUN=1
fi

if [ ! -f "$CONF" ]; then
    echo "offsite backup target not configured ($CONF absent); local backup preserved"
    exit 10
fi

# shellcheck source=/dev/null
source "$CONF"

BACKEND="${OFFSITE_BACKEND:-}"
TARGET="${OFFSITE_TARGET:-}"
INCLUDE_S3_DATA="${OFFSITE_INCLUDE_SEAWEEDFS_DATA:-0}"
S3_SYNC_MODE="${OFFSITE_S3_SYNC_MODE:-}"
S3_BUCKET_SOURCE="${OFFSITE_S3_BUCKET_SOURCE:-}"
S3_DATA_TARGET="${OFFSITE_S3_DATA_TARGET:-}"
SEAWEEDFS_QUIESCED="${OFFSITE_SEAWEEDFS_QUIESCED:-0}"
SYNC_KEYS="${OFFSITE_SYNC_KEYS:-0}"
KEYS_TARGET="${OFFSITE_KEYS_TARGET:-}"

if [ -z "$BACKEND" ] || [ -z "$TARGET" ]; then
    echo "offsite config invalid: OFFSITE_BACKEND and OFFSITE_TARGET are required" >&2
    exit 2
fi

strip_slashes() {
    printf '%s' "$1" | sed 's:/*$::'
}

is_root_target() {
    case "$1" in
        ""|"/"|*:) return 0 ;;
    esac
    return 1
}

targets_overlap() {
    local a="$1" b="$2"
    [ -z "$a" ] || [ -z "$b" ] && return 1
    if [ "$a" = "$b" ]; then
        return 0
    fi
    case "$a" in
        "$b"/*) return 0 ;;
    esac
    case "$b" in
        "$a"/*) return 0 ;;
    esac
    return 1
}

norm_target="$(strip_slashes "$TARGET")"
norm_keys_target="$(strip_slashes "$KEYS_TARGET")"
norm_s3_target="$(strip_slashes "$S3_DATA_TARGET")"

if is_root_target "$norm_target"; then
    echo "offsite config invalid: OFFSITE_TARGET cannot be empty or root-only" >&2
    exit 2
fi

if [ "$SYNC_KEYS" = 1 ]; then
    if is_root_target "$norm_keys_target"; then
        echo "offsite config invalid: OFFSITE_KEYS_TARGET is required and cannot be root-only when OFFSITE_SYNC_KEYS=1" >&2
        exit 2
    fi
    if targets_overlap "$norm_target" "$norm_keys_target"; then
        echo "offsite config invalid: OFFSITE_KEYS_TARGET must be a distinct non-overlapping vault from OFFSITE_TARGET" >&2
        exit 2
    fi
fi

if [ "$INCLUDE_S3_DATA" = 1 ] && [ -n "$S3_DATA_TARGET" ]; then
    if is_root_target "$norm_s3_target"; then
        echo "offsite config invalid: OFFSITE_S3_DATA_TARGET cannot be root-only" >&2
        exit 2
    fi
    if targets_overlap "$norm_target" "$norm_s3_target"; then
        echo "offsite config invalid: OFFSITE_S3_DATA_TARGET must not overlap OFFSITE_TARGET" >&2
        exit 2
    fi
    if [ "$SYNC_KEYS" = 1 ] && targets_overlap "$norm_keys_target" "$norm_s3_target"; then
        echo "offsite config invalid: OFFSITE_S3_DATA_TARGET must not overlap OFFSITE_KEYS_TARGET" >&2
        exit 2
    fi
fi

# Guard against torn raw .dat/.idx + LevelDB copies of live mutating seaweedfs_data volume.
if [ "$INCLUDE_S3_DATA" = 1 ]; then
    case "$S3_SYNC_MODE" in
        s3_immutable)
            if [ "$BACKEND" != "rclone" ] || [ -z "$S3_BUCKET_SOURCE" ] || [ -z "$S3_DATA_TARGET" ]; then
                echo "offsite config invalid: s3_immutable mode requires OFFSITE_BACKEND=rclone, OFFSITE_S3_BUCKET_SOURCE, and OFFSITE_S3_DATA_TARGET" >&2
                exit 2
            fi
            ;;
        quiesced_volume)
            if [ "$SEAWEEDFS_QUIESCED" != 1 ]; then
                echo "offsite config invalid: quiesced_volume mode requires OFFSITE_SEAWEEDFS_QUIESCED=1" >&2
                exit 2
            fi
            ;;
        *)
            echo "offsite config invalid: raw live seaweedfs_data sync is unsafe; set OFFSITE_S3_SYNC_MODE=s3_immutable (recommended) or quiesced_volume" >&2
            exit 2
            ;;
    esac
fi

run_cmd() {
    if [ "$DRY_RUN" = 1 ]; then
        echo "  \$ timeout $CMD_TIMEOUT $*"
        return 0
    fi
    timeout "$CMD_TIMEOUT" "$@"
}

case "$BACKEND" in
    rsync_ssh)
        SSH_OPTS="${OFFSITE_SSH_OPTS:--o BatchMode=yes -o ConnectTimeout=15}"
        run_cmd rsync -az --delete -e "ssh $SSH_OPTS" "$SRC_DIR/" "$TARGET" || exit $?
        if [ "$SYNC_KEYS" = 1 ]; then
            run_cmd rsync -az -e "ssh $SSH_OPTS" "$KEY_DIR/" "$KEYS_TARGET" || exit $?
        fi
        if [ "$INCLUDE_S3_DATA" = 1 ] && [ "$S3_SYNC_MODE" = "quiesced_volume" ] && [ -d "$SEAWEEDFS_DATA_DIR" ] && [ -n "$S3_DATA_TARGET" ]; then
            run_cmd rsync -az -e "ssh $SSH_OPTS" "$SEAWEEDFS_DATA_DIR/" "$S3_DATA_TARGET" || exit $?
        fi
        ;;
    rclone)
        RCLONE_FLAGS="${OFFSITE_RCLONE_FLAGS:---transfers 4 --checkers 8}"
        # shellcheck disable=SC2086
        run_cmd rclone sync "$SRC_DIR" "$TARGET" $RCLONE_FLAGS || exit $?
        if [ "$SYNC_KEYS" = 1 ]; then
            # Append-only copy so historical content-addressed keys are never deleted offsite.
            # shellcheck disable=SC2086
            run_cmd rclone copy "$KEY_DIR" "$KEYS_TARGET" $RCLONE_FLAGS || exit $?
        fi
        if [ "$INCLUDE_S3_DATA" = 1 ]; then
            if [ "$S3_SYNC_MODE" = "s3_immutable" ]; then
                # Immutable Iceberg parquet/avro/metadata object replication over S3 API (no raw .dat/.idx tearing).
                # shellcheck disable=SC2086
                run_cmd rclone copy "$S3_BUCKET_SOURCE" "$S3_DATA_TARGET" --immutable $RCLONE_FLAGS || exit $?
            elif [ "$S3_SYNC_MODE" = "quiesced_volume" ] && [ -d "$SEAWEEDFS_DATA_DIR" ] && [ -n "$S3_DATA_TARGET" ]; then
                # shellcheck disable=SC2086
                run_cmd rclone sync "$SEAWEEDFS_DATA_DIR" "$S3_DATA_TARGET" $RCLONE_FLAGS || exit $?
            fi
        fi
        ;;
    restic)
        PATHS=("$SRC_DIR")
        if [ "$INCLUDE_S3_DATA" = 1 ] && [ "$S3_SYNC_MODE" = "quiesced_volume" ] && [ -d "$SEAWEEDFS_DATA_DIR" ]; then
            PATHS+=("$SEAWEEDFS_DATA_DIR")
        fi
        run_cmd restic -r "$TARGET" backup "${PATHS[@]}" || exit $?
        if [ "$SYNC_KEYS" = 1 ]; then
            run_cmd restic -r "$KEYS_TARGET" backup "$KEY_DIR" || exit $?
        fi
        ;;
    *)
        echo "unsupported OFFSITE_BACKEND: $BACKEND" >&2
        exit 2
        ;;
esac

exit 0
