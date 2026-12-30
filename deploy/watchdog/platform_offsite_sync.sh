#!/usr/bin/env bash
# Pluggable offsite replication helper for platform backups.
# Exit codes:
#   0  - offsite sync succeeded (or dry-run)
#   10 - offsite target not configured (missing config file); local backup remains valid
#   >0 - offsite sync failed (misconfigured or transport error)
set -uo pipefail

CONF="${PLATFORM_OFFSITE_CONF:-/etc/dpf-backup/offsite.conf}"
SRC_DIR="${PLATFORM_BACKUP_DEST:-/root/backups/platform}"
KEY_DIR="${PLATFORM_BACKUP_KEY_DIR:-/root/backups/platform-keys}"
SEAWEEDFS_DATA_DIR="${SEAWEEDFS_DATA_DIR:-/var/lib/docker/volumes/seaweedfs_data/_data}"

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
SYNC_KEYS="${OFFSITE_SYNC_KEYS:-0}"
KEYS_TARGET="${OFFSITE_KEYS_TARGET:-}"

if [ -z "$BACKEND" ] || [ -z "$TARGET" ]; then
    echo "offsite config invalid: OFFSITE_BACKEND and OFFSITE_TARGET are required" >&2
    exit 2
fi

run_cmd() {
    if [ "$DRY_RUN" = 1 ]; then
        echo "  \$ $*"
        return 0
    fi
    "$@"
}

case "$BACKEND" in
    rsync_ssh)
        SSH_OPTS="${OFFSITE_SSH_OPTS:--o BatchMode=yes -o ConnectTimeout=15}"
        run_cmd rsync -az --delete -e "ssh $SSH_OPTS" "$SRC_DIR/" "$TARGET" || exit $?
        if [ "$SYNC_KEYS" = 1 ] && [ -n "$KEYS_TARGET" ]; then
            run_cmd rsync -az -e "ssh $SSH_OPTS" "$KEY_DIR/" "$KEYS_TARGET" || exit $?
        fi
        if [ "$INCLUDE_S3_DATA" = 1 ] && [ -d "$SEAWEEDFS_DATA_DIR" ] && [ -n "${OFFSITE_S3_DATA_TARGET:-}" ]; then
            run_cmd rsync -az -e "ssh $SSH_OPTS" "$SEAWEEDFS_DATA_DIR/" "$OFFSITE_S3_DATA_TARGET" || exit $?
        fi
        ;;
    rclone)
        RCLONE_FLAGS="${OFFSITE_RCLONE_FLAGS:---transfers 4 --checkers 8}"
        # shellcheck disable=SC2086
        run_cmd rclone sync "$SRC_DIR" "$TARGET" $RCLONE_FLAGS || exit $?
        if [ "$SYNC_KEYS" = 1 ] && [ -n "$KEYS_TARGET" ]; then
            # shellcheck disable=SC2086
            run_cmd rclone sync "$KEY_DIR" "$KEYS_TARGET" $RCLONE_FLAGS || exit $?
        fi
        if [ "$INCLUDE_S3_DATA" = 1 ] && [ -d "$SEAWEEDFS_DATA_DIR" ] && [ -n "${OFFSITE_S3_DATA_TARGET:-}" ]; then
            # shellcheck disable=SC2086
            run_cmd rclone sync "$SEAWEEDFS_DATA_DIR" "$OFFSITE_S3_DATA_TARGET" $RCLONE_FLAGS || exit $?
        fi
        ;;
    restic)
        PATHS=("$SRC_DIR")
        if [ "$INCLUDE_S3_DATA" = 1 ] && [ -d "$SEAWEEDFS_DATA_DIR" ]; then
            PATHS+=("$SEAWEEDFS_DATA_DIR")
        fi
        run_cmd restic -r "$TARGET" backup "${PATHS[@]}" || exit $?
        if [ "$SYNC_KEYS" = 1 ] && [ -n "$KEYS_TARGET" ]; then
            run_cmd restic -r "$KEYS_TARGET" backup "$KEY_DIR" || exit $?
        fi
        ;;
    *)
        echo "unsupported OFFSITE_BACKEND: $BACKEND" >&2
        exit 2
        ;;
esac

exit 0
